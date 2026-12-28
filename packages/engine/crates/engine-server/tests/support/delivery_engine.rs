//! A real single Engine process, signed product requests and a read-only view
//! of its SQLite file, for the cross-agent delivery scenarios. The scripted
//! Responses model peer lives in `engine_fixture_support::dispatch_responses`.
//!
//! The fixture exposes only what a product or an operator can see: the HTTP
//! surface, the readiness diagnostics, and the durable rows. Tests observe
//! deliveries through `journal`, `inbox`, `delivery_outbox` and `view_agent`.

use std::{
    fs,
    process::Stdio,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    time::timeout,
};

pub const BUDGET: Duration = Duration::from_secs(30);
/// In-process SQLite poll interval (AGENTS.md "可靠性约束").
pub const SQLITE_POLL: Duration = Duration::from_millis(10);
/// One HTTP round trip to the Engine listener.
pub const HTTP_POLL: Duration = Duration::from_millis(50);

/// The delivery pump's two periods as this fixture's Engine runs them.
///
/// Production defaults are a 5 s repair tick and a 30 s least interval
/// between fault reports. Two scenarios wait for a fault report, and a report
/// is due only on a patrol tick, so what they wait is the behaviour's own
/// period: the AGENTS.md exception "the behaviour under test is time passing".
/// The Engine reads both from the `ANYWHERE_TEST_DELIVERY_*_INTERVAL_MS`
/// variables (its `PumpPeriods::from_env`), which no deployment key reads and
/// nothing but this fixture sets; unset, the Engine keeps the defaults. Only
/// a debug build reads them: a release build always keeps the defaults, so
/// the test binary this fixture launches is the dev-profile one.
/// Both are shortened together on purpose: shortening only the fault interval
/// would leave the report waiting for the next 5 s tick, so the period under
/// test would still be 5 s.
pub const PUMP_PATROL_INTERVAL: Duration = Duration::from_millis(250);
pub const PUMP_FAULT_INTERVAL: Duration = Duration::from_millis(1_000);

/// The environment a fixture Engine is started with, so that every launcher
/// of the subprocess (a fresh start and a restart alike) hands it the same
/// periods.
fn pump_periods() -> [(String, String); 2] {
    [
        (
            "ANYWHERE_TEST_DELIVERY_PATROL_INTERVAL_MS".to_owned(),
            PUMP_PATROL_INTERVAL.as_millis().to_string(),
        ),
        (
            "ANYWHERE_TEST_DELIVERY_FAULT_INTERVAL_MS".to_owned(),
            PUMP_FAULT_INTERVAL.as_millis().to_string(),
        ),
    ]
}

/// One journal row, as the Engine committed it.
///
/// `step`, `source_key` and `commit_first_seq` are not asserted on directly.
/// They are what the on-timeout diagnostic printout shows, which is how a
/// failing scenario is diagnosed, so they are kept and marked rather than
/// removed (the same treatment `pg_statement_counts.rs` gives a fixture).
#[derive(Clone, Debug)]
pub struct Fact {
    pub seq: i64,
    #[allow(dead_code)]
    pub step: Option<i64>,
    pub kind: String,
    pub content: Value,
    #[allow(dead_code)]
    pub source_key: Option<String>,
    #[allow(dead_code)]
    pub commit_first_seq: Option<i64>,
}

pub struct Engine {
    pub dir: TempDir,
    process: Child,
    pub db: Connection,
    client: Client,
    url: String,
    token: String,
    /// The Engine's own stderr, as written so far. Diagnostics such as the
    /// delivery pump's fault report go here.
    stderr_path: std::path::PathBuf,
}

impl Engine {
    /// Start an isolated `single` Engine with an in-process bus and no Device.
    pub async fn start() -> Self {
        Self::start_with(|_| {}).await
    }

    /// The same fixture with extra `server` keys merged in.
    pub async fn start_with(server: impl FnOnce(&mut Value)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("engine.db");
        let mut settings = json!({
            "deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
        });
        server(&mut settings);
        settings["transport_key"] = json!(fixture_transport_key::TRANSPORT_KEY_PEM);
        let config = dir.path().join("engine.json");
        fs::write(
            &config,
            json!({
                "server":settings,
                "components":{"store":{"type":"sqlite","config":{"path":database}},
                              "message_bus":{"type":"in_process"}},
                "auth":{"allow_product_registration":true},
            })
            .to_string(),
        )
        .unwrap();
        let (process, url) = launch(&dir, &config).await;
        let client = Client::builder()
            .no_proxy()
            // A durable-state check may sit out the listener's idle deadline.
            .pool_max_idle_per_host(0)
            .timeout(BUDGET)
            .build()
            .unwrap();
        let token = register_product(&client, &url).await;
        let db = open_read_view(&database);
        Self {
            stderr_path: dir.path().join("engine.stderr"),
            dir,
            process,
            db,
            client,
            url,
            token,
        }
    }

    /// Everything the Engine has written to stderr so far.
    pub fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }

    /// A second, writable connection to the same file. Tests use it only to
    /// install and remove fault-injection triggers between Engine steps.
    pub fn probe(&self) -> Connection {
        let probe = Connection::open_with_flags(
            self.dir.path().join("engine.db"),
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .unwrap();
        probe.busy_timeout(Duration::from_secs(2)).unwrap();
        probe
    }

    pub async fn post_response(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .unwrap();
        (response.status(), response.json().await.unwrap())
    }

    pub async fn post(&self, path: &str, body: Value) -> Value {
        let (status, body) = self.post_response(path, body).await;
        assert!(status.is_success(), "{path}: {status} {}", body["error"]);
        body
    }

    pub async fn create_session(&self, request_id: &str, main_agent_id: &str) -> String {
        self.post(
            "/sessions/create",
            json!({"main_agent_id":main_agent_id,"request_id":request_id}),
        )
        .await["session_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// Submit one product message and require the `accepted` receipt.
    pub async fn submit(&self, session: &str, request_id: &str, text: &str, config: &Value) {
        let receipt = self
            .post(
                "/sessions/inputs/submit",
                json!({
                    "session_id":session,"request_id":request_id,
                    "input":{"kind":"message","text":text},"config":config,
                }),
            )
            .await;
        assert_eq!(
            receipt,
            json!({"request_id":request_id,"status":"accepted"})
        );
    }

    /// Stop one Run of the main agent through the product stop endpoint.
    pub async fn stop_run(&self, session: &str, run_id: &str) -> Value {
        self.post(
            "/sessions/stop",
            json!({"session_id":session,"run_id":run_id}),
        )
        .await
    }

    pub async fn stop_subagent(&self, session: &str, agent_id: &str) -> (StatusCode, Value) {
        self.post_response(
            "/v1/sessions/subagents/stop",
            json!({"session_id":session,"agent_id":agent_id}),
        )
        .await
    }

    pub async fn archive(&self, session: &str, request_id: &str) -> (StatusCode, Value) {
        self.post_response(
            "/sessions/archive",
            json!({"session_id":session,"request_id":request_id}),
        )
        .await
    }

    /// The Engine's own readiness diagnostics: the scheduler's patrol counter
    /// and other node-level gauges. Read it over HTTP like an operator would.
    ///
    /// `/readyz` answers 503 until the startup recovery barrier has opened and
    /// the first patrol round has run, so readiness is a fact to wait for, not
    /// to assume. Each attempt is one HTTP round trip, hence the 50 ms interval.
    pub async fn diagnostics(&self) -> Value {
        let body = timeout(BUDGET, async {
            loop {
                let response = self
                    .client
                    .get(format!("{}/readyz", self.url))
                    .send()
                    .await
                    .unwrap();
                if response.status() == StatusCode::OK {
                    let body: Value = response.json().await.unwrap();
                    assert_eq!(body["ok"], true);
                    return body;
                }
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                tokio::time::sleep(HTTP_POLL).await;
            }
        })
        .await
        .expect("the Engine becomes ready within the budget");
        body["diagnostics"].clone()
    }

    /// Number of scheduler patrol rounds the node reports so far.
    pub async fn patrol_rounds(&self) -> u64 {
        self.diagnostics().await["patrol_rounds"]
            .as_u64()
            .expect("the readiness diagnostics report the patrol counter")
    }

    pub fn journal(&self, session: &str, agent: &str) -> Vec<Fact> {
        self.db
            .prepare_cached(
                "SELECT seq, step, type, content, source_key, commit_first_seq
                 FROM journal WHERE session_id=?1 AND agent_id=?2 ORDER BY seq",
            )
            .unwrap()
            .query_map([session, agent], |row| {
                let content: String = row.get(3)?;
                Ok(Fact {
                    seq: row.get(0)?,
                    step: row.get(1)?,
                    kind: row.get(2)?,
                    content: serde_json::from_str(&content).unwrap(),
                    source_key: row.get(4)?,
                    commit_first_seq: row.get(5)?,
                })
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Rows of `delivery_outbox` for one session in production order.
    pub fn outbox(&self, session: &str) -> Vec<OutboxRow> {
        self.db
            .prepare_cached(
                "SELECT delivery_id, source_agent, target_agent, kind, attempts, last_failure,
                        claim_until IS NOT NULL AND claim_until > unixepoch('subsec'),
                        next_attempt_at - recorded_at, recorded_at,
                        unixepoch('subsec') - recorded_at, next_attempt_at
                 FROM delivery_outbox WHERE session_id=?1 ORDER BY recorded_seq",
            )
            .unwrap()
            .query_map([session], |row| {
                Ok(OutboxRow {
                    delivery_id: row.get(0)?,
                    source: row.get(1)?,
                    target: row.get(2)?,
                    kind: row.get(3)?,
                    attempts: row.get(4)?,
                    last_failure: row.get(5)?,
                    claimed: row.get(6)?,
                    delay_s: row.get(7)?,
                    recorded_at: row.get(8)?,
                    waiting_s: row.get(9)?,
                    next_attempt_at: row.get(10)?,
                })
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Unread inbox items of one agent in arrival order.
    pub fn inbox(&self, session: &str, agent: &str) -> Vec<Value> {
        self.db
            .prepare_cached(
                "SELECT json_object('request_id',request_id,'kind',kind,'title',title,'body',body,
                        'wake',wake,'origin',json(origin))
                 FROM inbox WHERE session_id=?1 AND agent_id=?2 ORDER BY arrival",
            )
            .unwrap()
            .query_map([session, agent], |row| {
                let raw: String = row.get(0)?;
                Ok(serde_json::from_str(&raw).unwrap())
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// `view_agent` status of one agent.
    pub fn status(&self, session: &str, agent: &str) -> Option<String> {
        self.db
            .query_row(
                "SELECT status FROM view_agent WHERE session_id=?1 AND agent_id=?2",
                [session, agent],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    }

    /// The Run an agent currently holds, from `view_agent`.
    pub fn run_id(&self, session: &str, agent: &str) -> Option<String> {
        self.db
            .query_row(
                "SELECT run_id FROM view_agent WHERE session_id=?1 AND agent_id=?2",
                [session, agent],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .unwrap()
            .flatten()
    }

    pub fn active_lease(&self, session: &str, agent: &str) -> bool {
        self.db
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id=?1 AND agent_id=?2
                                AND expires_at > unixepoch('subsec'))",
                [session, agent],
                |row| row.get(0),
            )
            .unwrap()
    }


    pub async fn stop(mut self) {
        self.process
            .stdin
            .take()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(BUDGET, self.process.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }

    /// SIGKILL the process without any shutdown, as a crash would, and keep
    /// the fixture directory so a successor can reopen the same file.
    pub async fn crash(mut self) -> Crashed {
        self.process.start_kill().unwrap();
        timeout(BUDGET, self.process.wait()).await.unwrap().unwrap();
        drop(self.db);
        Crashed {
            dir: self.dir,
            token: self.token,
        }
    }
}

/// A crashed Engine's persisted state, ready to be reopened.
pub struct Crashed {
    dir: TempDir,
    token: String,
}

impl Crashed {
    /// A read-only view of the file left behind by the crashed process.
    pub fn db(&self) -> Connection {
        open_read_only(&self.dir.path().join("engine.db"))
    }

    /// Start a successor on the same file and configuration. The product
    /// registration is durable, so the same token authenticates.
    pub async fn restart(self) -> Engine {
        let Self { dir, token } = self;
        let config = dir.path().join("engine.json");
        let (process, url) = launch(&dir, &config).await;
        let client = Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .timeout(BUDGET)
            .build()
            .unwrap();
        let db = open_read_view(&dir.path().join("engine.db"));
        Engine {
            stderr_path: dir.path().join("engine.stderr"),
            dir,
            process,
            db,
            client,
            url,
            token,
        }
    }
}

async fn launch(dir: &TempDir, config: &std::path::Path) -> (Child, String) {
    let stderr = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.path().join("engine.stderr"))
        .expect("open the Engine's stderr capture");
    let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
    command
        .env_clear()
        .envs(fixture_environment::system_environment())
        .envs(pump_periods())
        .current_dir(dir.path())
        .arg("--config")
        .arg(config)
        .arg("--parent-control")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true);
    if cfg!(windows) {
        command
            .env("TEMP", dir.path())
            .env("TMP", dir.path())
            .env("USERPROFILE", dir.path());
    }
    let mut process = command.spawn().expect("start isolated Engine");
    let mut announced = String::new();
    timeout(
        BUDGET,
        BufReader::new(process.stdout.take().unwrap()).read_line(&mut announced),
    )
    .await
    .unwrap()
    .unwrap();
    let url = announced
        .trim_end()
        .strip_prefix("Engine started: ")
        .expect("Engine listener")
        .to_owned();
    (process, url)
}

/// The fixture's view of a database while the Engine that owns it is running.
///
/// Deliberately not `SQLITE_OPEN_READ_ONLY`. In rollback-journal mode a
/// pager-level read-only connection that takes its SHARED lock while the
/// Engine *rolls back* a transaction can see the journal vanish between
/// `access()` and `open()` inside `hasHotJournal()`; SQLite treats that
/// as a hot journal (its own Ticket #3883 comment) and, because the
/// connection is read-only, returns `SQLITE_READONLY_ROLLBACK` (776) instead
/// of reading. Committing never does this (it takes EXCLUSIVE before deleting
/// the journal), which is why only rollback-heavy scenarios such as
/// `delivery_backoff` hit it, and only under load. A rollback never escalates
/// to EXCLUSIVE, so the window cannot be closed by locking.
///
/// `query_only` keeps the pager writable so the read-only branch is not
/// taken, and still rejects every write at the SQL layer (asserted below).
fn open_read_view(database: &std::path::Path) -> Connection {
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    db.pragma_update(None, "query_only", true).unwrap();
    db.busy_timeout(Duration::from_secs(2)).unwrap();
    db
}

/// A pager-level read-only view of a file whose Engine is *not* running: the
/// one a crashed Engine left behind. Here there is no concurrent rollback, so
/// a hot journal is real and 776 is the correct answer; recovery belongs to
/// the successor Engine, never to the fixture.
fn open_read_only(database: &std::path::Path) -> Connection {
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(2)).unwrap();
    db
}

#[cfg(test)]
mod read_view {
    use super::open_read_view;
    use rusqlite::Connection;

    /// The running-Engine view must not be able to write. `query_only` is what
    /// keeps it read-only now that the pager is opened read-write.
    #[test]
    fn the_running_engine_view_still_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("engine.db");
        // The view is opened without SQLITE_OPEN_CREATE, so like the real
        // fixture it requires a database the Engine has already created.
        Connection::open(&database)
            .unwrap()
            .execute_batch("CREATE TABLE marker(x)")
            .unwrap();
        let db = open_read_view(&database);
        let error = db
            .execute_batch("CREATE TABLE probe(x); INSERT INTO probe VALUES (1);")
            .expect_err("a write through the running-Engine view must fail");
        assert_eq!(
            error,
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error {
                    code: rusqlite::ErrorCode::ReadOnly,
                    extended_code: 8,
                },
                Some("attempt to write a readonly database".to_owned()),
            ),
            "the write must be refused as SQLITE_READONLY, not silently accepted: {error}"
        );
        // Nothing was created, through a connection that is allowed to look.
        let probe = Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .unwrap();
        let tables: i64 = probe
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name = 'probe'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0, "the refused write left no table behind");
    }
}

/// One `delivery_outbox` row. Only `delivery_id`, `kind`, `attempts`,
/// `last_failure`, `claimed` and `next_attempt_at` are asserted on; the rest
/// are read by the on-timeout diagnostic printout and are kept for that.
#[derive(Clone, Debug)]
pub struct OutboxRow {
    pub delivery_id: String,
    #[allow(dead_code)]
    pub source: String,
    #[allow(dead_code)]
    pub target: String,
    pub kind: String,
    pub attempts: i64,
    pub last_failure: Option<String>,
    /// Whether an unexpired claim is held right now.
    pub claimed: bool,
    /// `next_attempt_at - recorded_at` in seconds. Not the computed backoff
    /// delay: that also counts the time since the delivery was recorded.
    #[allow(dead_code)]
    pub delay_s: f64,
    #[allow(dead_code)]
    pub recorded_at: f64,
    /// Seconds since the delivery was recorded, on the database clock.
    #[allow(dead_code)]
    pub waiting_s: f64,
    /// Absolute database-clock time of the next attempt.
    pub next_attempt_at: f64,
}

/// SA-14: the child id derives from the exact session and call bytes.
pub fn child_id(session: &str, call_id: &str) -> String {
    let digest = Sha256::digest(format!("{session}\0{call_id}").as_bytes());
    format!("c-{}", &format!("{digest:x}")[..12])
}

/// Poll a durable fact until `read` returns a value, or panic at `budget`.
/// The poll reads SQLite in-process, so the interval is 10 ms (AGENTS.md).
pub async fn eventually<T>(what: &str, budget: Duration, mut read: impl FnMut() -> Option<T>) -> T {
    timeout(budget, async {
        loop {
            if let Some(value) = read() {
                return value;
            }
            tokio::time::sleep(SQLITE_POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

/// The same poll, bound to one session. On a timeout it prints what the Engine
/// did persist for every agent of that session, so a failure shows the step
/// that did not commit instead of only an elapsed time. Nothing is printed
/// when the fact arrives.
///
/// The closure reads and judges in one call and the value it returns is the
/// caller's: a test must not follow an `eventually_in` with a *second* read of
/// the same row and assert on that, because the Engine keeps running between
/// the two reads (AGENTS.md: poll on the durable fact, then act on the fact
/// that was read).
pub async fn eventually_in<T>(
    engine: &Engine,
    session: &str,
    what: &str,
    budget: Duration,
    mut read: impl FnMut() -> Option<T>,
) -> T {
    match timeout(budget, async {
        loop {
            if let Some(value) = read() {
                return value;
            }
            tokio::time::sleep(SQLITE_POLL).await;
        }
    })
    .await
    {
        Ok(value) => value,
        Err(_) => {
            let agents: Vec<String> = engine
                .db
                .prepare_cached(
                    "SELECT agent_id FROM view_agent WHERE session_id=?1 ORDER BY agent_id",
                )
                .unwrap()
                .query_map([session], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            for agent in agents {
                for row in engine.journal(session, &agent) {
                    eprintln!(
                        "[delivery fixture] {session}/{agent} seq={} step={:?} {} {}",
                        row.seq, row.step, row.kind, row.content
                    );
                }
            }
            eprintln!(
                "[delivery fixture] {session} outbox={:?} lease_main={} status_main={:?}",
                engine.outbox(session),
                engine.active_lease(session, "m"),
                engine.status(session, "m")
            );
            panic!("timed out waiting for {what}")
        }
    }
}

/// Wait for one `delivery_outbox` row of a session to satisfy `when`, and
/// return exactly the snapshot that satisfied it.
///
/// This is the synchronisation point between the fixture and the Engine for
/// every step that must land *between* two Engine actions on the same row
/// (dropping a fault trigger, planting a claim, ageing a row). The snapshot
/// is taken and judged by one `outbox()` read, so what the caller asserts on
/// afterwards is the row it waited for, not a later state of it.
///
/// `what` names the condition; it is only used in the timeout diagnostic.
pub async fn eventually_outbox(
    engine: &Engine,
    session: &str,
    what: &str,
    budget: Duration,
    mut when: impl FnMut(&OutboxRow) -> bool,
) -> OutboxRow {
    eventually_in(engine, session, what, budget, || {
        engine
            .outbox(session)
            .into_iter()
            .find(|row| when(row))
    })
    .await
}

async fn register_product(client: &Client, url: &str) -> String {
    let registered: Value = client
        .post(format!("{url}/v1/products"))
        .json(&json!({"name":"Delivery fixture","product_id":PRODUCT}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(registered["product_id"], PRODUCT);
    let key =
        RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap()).unwrap();
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
            "product_auth_version":"1","product_key_version":"1",
        })
        .to_string(),
    );
    let public = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(key).sign(public.as_bytes());
    format!("{public}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

const PRODUCT: &str = "delivery-fixture";

#[path = "../engine_fixture_support/environment.rs"]
mod fixture_environment;
#[path = "../engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
