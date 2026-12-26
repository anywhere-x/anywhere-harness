//! Write, Edit and CopyFile declare the file change on the completed call (TL-16).
//!
//! The declaration lives on `tool.ended` (`payload.file_change`), never in the
//! result text the model sees. The public timeline card reads the same field and
//! keeps internal path and permission facts out.
//!
//! @scenario file-change-declared@e28b2bd93dc3a863
//! @proves TL-16

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;
#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    fs,
    path::Path,
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    time::timeout,
};

const BUDGET: Duration = Duration::from_secs(60);
const PRODUCT: &str = "fixture-file-change";
const DIFF_MAX_BYTES: usize = 1024 * 1024;
const DIFF_MAX_LINES: usize = 20000;
const PATCH_LIMIT: usize = 256 * 1024;

struct Engine {
    child: Child,
    base_url: String,
    http: Client,
}

impl Engine {
    async fn start(root: &Path, read: &Path, write: &Path) -> Self {
        let config = root.join("fixture-engine.json");
        fs::write(
            &config,
            json!({
                "server":{
                    "deployment_mode":"single", "host":"127.0.0.1", "port":0,
                    "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                    "local_devices":"allow",
                    "local_runtime":{"profile_dir":root.join("runtime-profile"),
                        "device_executable":fixture_device_binary::device_binary(),"scope":{
                        "operations":["file.stat","file.read","file.write","file.list","file.delete","file.move","file.mkdir"],
                        "read_roots":[read], "write_roots":[write],
                        "deny_roots":[], "allow_unsandboxed":true,
                    }},
                },
                "components":{"store":{"type":"sqlite","config":{"path":"fixture.db"}},
                    "message_bus":{"type":"in_process"}},
                "auth":{"allow_product_registration":true},
            })
            .to_string(),
        )
        .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        #[cfg(windows)]
        command.env("TEMP", root).env("TMP", root).env("USERPROFILE", root);
        let mut child = command
            .current_dir(root)
            .arg("--config")
            .arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("start the fixture Engine");
        let mut line = String::new();
        let stdout = child.stdout.take().unwrap();
        let count = timeout(BUDGET, BufReader::new(stdout).read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        if count == 0 {
            let mut stderr = String::new();
            timeout(
                BUDGET,
                child.stderr.take().unwrap().read_to_string(&mut stderr),
            )
            .await
            .unwrap()
            .unwrap();
            panic!("fixture Engine exited before announcing readiness: {stderr}");
        }
        let base_url = line
            .trim_end()
            .strip_prefix("Engine started: ")
            .unwrap()
            .to_owned();
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .pool_max_idle_per_host(0)
            .timeout(BUDGET)
            .build()
            .unwrap();
        Self {
            child,
            base_url,
            http,
        }
    }

    async fn register(&self) -> String {
        let registration = self
            .post(
                "/v1/products",
                None,
                json!({"name":"Isolated fixture", "product_id":PRODUCT}),
            )
            .await;
        let key = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap())
            .unwrap();
        let key = SigningKey::<Sha256>::new(key);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let body = URL_SAFE_NO_PAD.encode(
            json!({"iss":PRODUCT,"aud":"anywhere-engine","iat":now,
            "exp":now+300,"product_auth_version":"1","product_key_version":"1"})
            .to_string(),
        );
        let payload = format!("{head}.{body}");
        format!(
            "{payload}.{}",
            URL_SAFE_NO_PAD.encode(key.sign(payload.as_bytes()).to_bytes())
        )
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> Value {
        let mut request = self
            .http
            .post(format!("{}{path}", self.base_url))
            .json(&body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let reply: Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{path}: {:?}", reply["error"]);
        reply
    }

    async fn stop(mut self) {
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(BUDGET, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

/// One scripted model turn: the first response replays the whole tool batch.
struct Model {
    base_url: String,
    seen: std::sync::Arc<tokio::sync::Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Model {
    async fn start(calls: Vec<(&'static str, Value)>) -> Self {
        use hyper::{server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let requests = seen.clone();
        let scripted = std::sync::Arc::new(calls);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let requests = requests.clone();
                let scripted = scripted.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        respond(request, requests.clone(), scripted.clone())
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self {
            base_url,
            seen,
            task,
        }
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn respond(
    request: hyper::Request<hyper::body::Incoming>,
    seen: std::sync::Arc<tokio::sync::Mutex<Vec<Value>>>,
    calls: std::sync::Arc<Vec<(&'static str, Value)>>,
) -> std::io::Result<hyper::Response<http_body_util::Full<hyper::body::Bytes>>> {
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;

    assert_eq!(request.uri().path(), "/v1/responses");
    let bytes = request
        .into_body()
        .collect()
        .await
        .map_err(std::io::Error::other)?
        .to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let mut seen = seen.lock().await;
    seen.push(body);
    let mut response = String::new();
    if seen.len() == 1 {
        for (index, (name, args)) in calls.iter().enumerate() {
            if *name == "apply_patch" {
                let input = args.as_str().unwrap();
                let mut item = json!({"type":"custom_tool_call","call_id":format!("fc-{index}"),
                    "id":format!("ctc-{index}"),"name":name,"input":""});
                response.push_str(&event("response.output_item.added", json!({"output_index":index,"item":item})));
                response.push_str(&event("response.custom_tool_call_input.delta", json!({"output_index":index,"delta":input})));
                item["input"] = json!(input);
                item["status"] = json!("completed");
                response.push_str(&event("response.output_item.done", json!({"output_index":index,"item":item})));
                continue;
            }
            response.push_str(&event(
                "response.output_item.done",
                json!({"output_index":index,"item":{
                    "type":"function_call","call_id":format!("fc-{index}"),"name":name,
                    "arguments":args.to_string(),
                }}),
            ));
        }
    } else {
        response.push_str(&event(
            "response.output_text.delta",
            json!({"delta":"Done"}),
        ));
    }
    response.push_str(&event(
        "response.completed",
        json!({"response":{"status":"completed"}}),
    ));
    Ok(hyper::Response::builder()
        .header("content-type", "text/event-stream")
        .body(Full::new(Bytes::from(response)))
        .unwrap())
}

fn event(kind: &str, mut body: Value) -> String {
    body["type"] = json!(kind);
    format!("event: {kind}\ndata: {body}\n\n")
}

fn ended_row(database: &Path, session: &str, call_id: &str) -> Value {
    let db =
        rusqlite::Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let raw: String = db
        .query_row(
            "SELECT content FROM journal WHERE session_id = ?1 AND call_id = ?2 AND type = 'tool.ended'",
            [session, call_id],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn patch_shape(change: &Value, change_kind: &str) {
    assert_eq!(change["change"], json!(change_kind));
    assert!(Path::new(change["path"].as_str().unwrap()).is_absolute());
    assert!(change["added"].is_number() || change["added"].is_null());
    assert!(change["removed"].is_number() || change["removed"].is_null());
    assert!(change["patch_truncated"].is_boolean());
    let patch = change["patch"].as_str().unwrap();
    assert!(!patch.starts_with("---"));
    assert!(!patch.starts_with("+++"));
    if !patch.is_empty() {
        assert!(patch.starts_with("@@"), "{}", &patch[..patch.len().min(40)]);
    }
    assert!(!patch.contains("\n--- "));
    assert!(!patch.contains("\n+++ "));
}

fn device_path(path: &Path) -> String {
    let text = path.to_str().unwrap();
    if cfg!(windows) {
        text.strip_prefix(r"\\?\").unwrap_or(text).replace('\\', "/")
    } else {
        text.into()
    }
}

fn file_locator(device_id: &str, path: &Path) -> String {
    let absolute = device_path(path);
    format!("file://{device_id}/{}", absolute.trim_start_matches('/'))
}

#[tokio::test]
// @scenario copy-file-resolved-paths@c4b74460e7d81c36
// @scenario file-tool-real-paths@99a8eaf9705f635a
async fn write_edit_and_copy_file_declare_the_file_change() {
    let directory = tempfile::tempdir().unwrap();
    let root = Path::new(&device_path(&fs::canonicalize(directory.path()).unwrap())).to_owned();
    let one = root.join("one");
    let two = root.join("two");
    fs::create_dir_all(&one).unwrap();
    fs::create_dir_all(&two).unwrap();

    // Sources and oversized targets exist before the Run.
    fs::write(one.join("src.txt"), b"from one\n").unwrap();
    fs::write(one.join("raw.bin"), b"a\x00b").unwrap();
    fs::write(one.join("bin.dat"), b"\x00not-text").unwrap();
    fs::write(one.join("huge.bin"), vec![b'x'; DIFF_MAX_BYTES + 1]).unwrap();
    fs::write(one.join("long.txt"), "a\n".repeat(DIFF_MAX_LINES + 1)).unwrap();
    fs::write(one.join("repeated.txt"), "a\n").unwrap();

    let engine = Engine::start(&root, &root, &root).await;
    let token = engine.register().await;
    let device_id = "fixture-device";
    let created = engine
        .post(
            "/sessions/create",
            Some(&token),
            json!({"main_agent_id":"m","request_id":"fixture-session"}),
        )
        .await;

    let rows = [
        "row-01", "row-02", "row-03", "row-04", "row-05", "row-06", "row-07", "row-08",
    ];
    let original: String = rows.iter().map(|row| format!("{row}\n")).collect();
    let big: String = (0..8000).map(|_| format!("{}\n", "x".repeat(40))).collect();
    let calls: Vec<(&'static str, Value)> = vec![
        (
            "Write",
            json!({"path":"note.txt", "content":"alpha\nbeta\n"}),
        ),
        ("Write", json!({"path":"rows.txt", "content":original})),
        (
            "Edit",
            json!({"path":"rows.txt", "old_text":"row-05", "new_text":"row-05-new"}),
        ),
        (
            "CopyFile",
            json!({"source_path":"src.txt",
                "target_path":file_locator(device_id, &two.join("dst.txt"))}),
        ),
        (
            "CopyFile",
            json!({"source_path":"raw.bin",
                "target_path":file_locator(device_id, &two.join("raw.bin"))}),
        ),
        ("Write", json!({"path":"big.txt", "content":big})),
        ("Write", json!({"path":"huge.bin", "content":"z\n"})),
        ("Write", json!({"path":"long.txt", "content":"z\n"})),
        ("Write", json!({"path":"bin.dat", "content":"now text\n"})),
        ("Write", json!({"path":"repeated.txt", "content":"b\na\na\n"})),
    ];
    let model = Model::start(calls).await;
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Write","CopyFile"]},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
            "base_url":model.base_url,"max_retries":0,"input_types":["text/plain"],"supports_custom_tools":false}],
        "devices":{"list":[{"id":"fixture-device","type":"local","root":root}]},
        "workspaces":{"active":"ws-1","list":[
            {"id":"ws-1","path":device_path(&one),"device":"fixture-device"},
            {"id":"ws-2","path":device_path(&two),"device":"fixture-device"},
        ]},
        "permission":{"presence":"unattended","attitude":"cautious","description":"Use the fixture",
            "paths":{"write":{"allow":[root.to_str()]},"read":{"deny":[]}},
            "rules":[{"tools":"*","agents":"*","decision":"allow"}]},
    });
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            Some(&token),
            json!({
                "session_id":created["session_id"], "request_id":"fixture-file-change",
                "input":{"kind":"message","text":"Use the fixture tools"},
                "config":config,
            }),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"fixture-file-change"}));

    let database = root.join("fixture.db");
    let deadline = tokio::time::Instant::now() + BUDGET;
    let terminal = loop {
        let db = rusqlite::Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let settled: Result<String, _> = db.query_row(
            "SELECT content FROM journal WHERE type='run.ended'",
            [],
            |row| row.get(0),
        );
        drop(db);
        match settled {
            Ok(result) => break serde_json::from_str::<Value>(&result).unwrap(),
            Err(rusqlite::Error::QueryReturnedNoRows) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
            Err(error) => panic!("fixture Run did not settle: {error}"),
        }
    };
    assert_eq!(terminal["outcome"], "completed", "{terminal}");

    let session = created["session_id"].as_str().unwrap();
    let row = |call: &str| ended_row(&database, session, call);
    let db = rusqlite::Connection::open_with_flags(
        &database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    ).unwrap();
    let dispatch = |call: &str| -> Value {
        let encoded: String = db.query_row(
            "SELECT content FROM journal WHERE session_id = ?1 AND type = 'tool.dispatched' AND call_id = ?2",
            [session, call], |row| row.get(0),
        ).unwrap();
        serde_json::from_str(&encoded).unwrap()
    };
    let write_dispatch = dispatch("fc-0");
    assert_eq!(write_dispatch["resolved_file"]["resolved_path"], json!(device_path(&one.join("note.txt"))));
    assert!(write_dispatch["allow_basis"].get("resolved_file").is_none());
    let copy_dispatch = dispatch("fc-3");
    assert_eq!(copy_dispatch["resolved_paths"]["target"]["resolved_path"], json!(device_path(&two.join("dst.txt"))));
    assert!(copy_dispatch["allow_basis"].get("resolved_paths").is_none());

    // A create is marked created and carries the diff block, not a file header.
    let note = row("fc-0");
    assert_eq!(note["outcome"], "completed");
    assert_eq!(note["message"]["content"], "written");
    let change = &note["file_change"];
    assert!(change.is_object(), "Write must declare file_change: {note}");
    patch_shape(change, "created");
    assert_eq!(change["path"], json!(device_path(&one.join("note.txt"))));
    assert_eq!(change["device_id"], json!(device_id));
    assert_eq!(change["added"], json!(2));
    assert_eq!(change["removed"], json!(0));
    assert_eq!(change["patch_truncated"], json!(false));
    assert!(change["patch"].as_str().unwrap().contains("+alpha\n"));
    assert!(change["patch"].as_str().unwrap().contains("+beta\n"));

    // An edit is marked modified with three lines of context and no file header.
    let edited = row("fc-2");
    assert_eq!(edited["outcome"], "completed");
    assert_eq!(edited["message"]["content"], "edited");
    let edit = &edited["file_change"];
    assert!(edit.is_object(), "Edit must declare file_change: {edited}");
    patch_shape(edit, "modified");
    assert_eq!(edit["path"], json!(device_path(&one.join("rows.txt"))));
    assert_eq!(edit["device_id"], json!(device_id));
    assert_eq!(edit["added"], json!(1));
    assert_eq!(edit["removed"], json!(1));
    let patch = edit["patch"].as_str().unwrap();
    assert!(patch.contains(" row-02\n"));
    assert!(patch.contains(" row-04\n"));
    assert!(patch.contains(" row-06\n"));
    assert!(!patch.contains("row-01"));
    assert!(patch.contains("-row-05\n"));
    assert!(patch.contains("+row-05-new\n"));

    // CopyFile declares the change about the target end.
    let copied = row("fc-3");
    assert_eq!(copied["outcome"], "completed");
    assert!(
        copied["message"]["content"]
            .as_str()
            .unwrap()
            .starts_with("copied ")
    );
    let copy = &copied["file_change"];
    assert!(
        copy.is_object(),
        "CopyFile must declare file_change: {copied}"
    );
    patch_shape(copy, "created");
    assert_eq!(copy["path"], json!(device_path(&two.join("dst.txt"))));
    assert_eq!(copy["device_id"], json!(device_id));
    assert_eq!(copy["added"], json!(1));
    assert_eq!(copy["removed"], json!(0));
    assert!(copy["patch"].as_str().unwrap().contains("+from one\n"));
    assert_eq!(fs::read(two.join("dst.txt")).unwrap(), b"from one\n");

    // A binary source copies without a declaration.
    let binary = row("fc-4");
    assert_eq!(binary["outcome"], "completed");
    assert!(binary.get("file_change").is_none(), "{binary}");
    assert_eq!(fs::read(two.join("raw.bin")).unwrap(), b"a\x00b");

    // An oversized patch is truncated and flagged; the counts stay complete.
    let big_row = row("fc-5");
    let big_change = &big_row["file_change"];
    assert!(big_change.is_object());
    assert_eq!(big_change["patch_truncated"], json!(true));
    assert!(big_change["patch"].as_str().unwrap().len() <= PATCH_LIMIT);
    assert_eq!(big_change["added"], json!(8000));
    assert_eq!(big_change["removed"], json!(0));
    assert!(big_change["patch"].as_str().unwrap().starts_with("@@"));

    // Old text over the byte or line budget: no diff, but the change remains.
    for (call, name) in [("fc-6", "huge.bin"), ("fc-7", "long.txt")] {
        let over = row(call);
        assert_eq!(over["outcome"], "completed", "{name}: {over}");
        let declaration = &over["file_change"];
        assert!(declaration.is_object(), "{name}: {over}");
        patch_shape(declaration, "modified");
        assert_eq!(declaration["added"], Value::Null);
        assert_eq!(declaration["removed"], Value::Null);
        assert_eq!(declaration["patch"], json!(""));
        assert_eq!(declaration["patch_truncated"], json!(true));
        assert_eq!(fs::read(one.join(name)).unwrap(), b"z\n");
    }

    // A binary target: the write succeeds and declares nothing.
    let overwritten = row("fc-8");
    assert_eq!(overwritten["outcome"], "completed");
    assert!(overwritten.get("file_change").is_none(), "{overwritten}");
    assert_eq!(fs::read(one.join("bin.dat")).unwrap(), b"now text\n");

    let repeated = row("fc-9");
    assert_eq!(repeated["outcome"], "completed");
    let change = &repeated["file_change"];
    patch_shape(change, "modified");
    assert_eq!(change["added"], 2);
    assert_eq!(change["removed"], 0);
    assert_eq!(change["patch_truncated"], false);
    assert_eq!(fs::read(one.join("repeated.txt")).unwrap(), b"b\na\na\n");

    // The model-visible result text never carries the patch.
    {
        let seen = model.seen.lock().await;
        assert_eq!(seen.len(), 2, "the fixture Run must reach a second turn");
        for body in seen.iter() {
            assert!(body.get("supports_custom_tools").is_none());
            let tools = body["tools"].as_array().unwrap();
            assert!(tools.iter().all(|tool| tool["type"] == "function"));
            assert_eq!(tools.iter().map(|t| t["name"].as_str().unwrap()).collect::<Vec<_>>(), ["Write", "Edit", "CopyFile"]);
        }
        let outputs = seen[1]["input"].as_array().unwrap();
        for item in outputs
            .iter()
            .filter(|item| item["type"] == "function_call_output")
        {
            let output = item["output"].as_str().unwrap();
            assert!(
                !output.contains("@@"),
                "patch leaked into the model text: {output}"
            );
        }
        let output = |id: &str| {
            outputs
                .iter()
                .find(|item| item["type"] == "function_call_output" && item["call_id"] == id)
                .and_then(|item| item["output"].as_str())
                .unwrap()
                .to_owned()
        };
        assert_eq!(output("fc-0").split_once('>').unwrap().1, "written</tool-result>");
        assert_eq!(output("fc-2").split_once('>').unwrap().1, "edited</tool-result>");
        assert!(output("fc-3").split_once('>').unwrap().1.starts_with("copied "));
        drop(seen);
    }

    // The public timeline card carries the same declaration and no internal facts.
    let opening = engine
        .post(
            "/sessions/timeline/read",
            Some(&token),
            json!({"session_id":session}),
        )
        .await;
    assert_eq!(opening["snapshot"]["main_agent_id"], "m");
    let runs: Vec<_> = opening["items"].as_array().unwrap().iter()
        .filter(|item| item["kind"] == "run")
        .collect();
    let [run] = runs.as_slice() else {
        panic!("expected one Run on the first page: {opening}");
    };
    let run_id = run["run_id"].as_str().unwrap();
    let timeline = engine
        .post(
            "/sessions/timeline/read",
            Some(&token),
            json!({"session_id":session, "run_id":run_id}),
        )
        .await;
    assert_eq!(timeline["run"]["run_id"], run_id);
    let cards: Vec<_> = timeline["items"].as_array().unwrap().iter()
        .filter(|item| item["kind"] == "tool.ended")
        .collect();
    assert_eq!(cards.len(), 10, "{timeline}");
    for (card, call) in cards.iter().zip([
        "fc-0", "fc-1", "fc-2", "fc-3", "fc-4", "fc-5", "fc-6", "fc-7", "fc-8", "fc-9",
    ]) {
        assert_eq!(card["call_id"], call);
        assert!(
            card.get("resolved_file").is_none()
                && card.get("resolved_paths").is_none()
                && card.get("allow_basis").is_none()
                && card.get("device_directories").is_none(),
            "internal facts must stay out of the public card: {card}"
        );
        let journal_row = row(call);
        assert_eq!(
            card.get("file_change").is_some(),
            journal_row.get("file_change").is_some(),
            "the timeline card and the journal read the same declaration for {call}"
        );
        if let Some(change) = card.get("file_change") {
            assert_eq!(change["path"], journal_row["file_change"]["path"]);
            assert_eq!(change["device_id"], journal_row["file_change"]["device_id"]);
            assert_eq!(change["added"], journal_row["file_change"]["added"]);
        }
    }

    engine.stop().await;
}

// @scenario patch-context-matching@c6d2f58667850e2e
// @scenario patch-replace-text@c97a9b2bbdd93db2
// @scenario patch-add-marker@ad22d4f64b3d57f0
// @scenario patch-hunk-diagnostics@3f704ac573528dc2
// @scenario write-custom-patch@b3695c1100df2e0d
#[tokio::test]
async fn custom_patch_round_trip() {
    #[cfg(target_os = "macos")]
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    #[cfg(not(target_os = "macos"))]
    let temp = tempfile::tempdir().unwrap();
    let root = Path::new(&device_path(&temp.path().canonicalize().unwrap())).to_owned();
    let work = root.join("work");
    fs::create_dir_all(work.join("keep")).unwrap();
    fs::write(work.join("keep/note"), "safe").unwrap();
    fs::write(work.join("old"), "one\ntwo\nthree\n").unwrap();
    fs::write(work.join("remove"), "gone\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink("keep", work.join("alias-dir")).unwrap();
        symlink("note", work.join("keep/link")).unwrap();
        fs::write(work.join("keep/delete-me"), "remove").unwrap();
        fs::write(work.join("keep/move-me"), "move").unwrap();
    }
    #[cfg(target_os = "macos")]
    let declared = temp.path().join("work");
    #[cfg(not(target_os = "macos"))]
    let declared = work.clone();
    #[cfg(target_os = "macos")]
    let tmp_delete = {
        fs::write(work.join("temp-item"), "temp").unwrap();
        format!("*** Delete File: {}", declared.join("temp-item").display())
    };
    let engine = Engine::start(&root, &work, &declared).await;
    let token = engine.register().await;
    let created = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"patch-session"})).await;
    let session = created["session_id"].as_str().unwrap();
    fs::write(work.join("repeat"), "first\nold\nsecond\nold\n").unwrap();
    fs::write(work.join("dupe"), "old\nold\n").unwrap();
    fs::write(work.join("unordered"), "first\nsecond\n").unwrap();
    fs::write(work.join("partial"), "first\nsecond\n").unwrap();
    fs::write(work.join("long"), "  前缀：原文，末尾。\r\n").unwrap();
    fs::write(work.join("rename"), "before\n").unwrap();
    fs::write(work.join("renamed"), "occupied\n").unwrap();
    let extra_marker = "*** Add File: marker-a\n@@\n+@@\n+\n*** Add File: marker-b\n@@\n+hello";
    let invalid_markers = [
        ("*** Add File: no-first\n+safe\n*** Add File: no-double\n@@\n@@\n+bad", 6),
        ("*** Add File: no-first\n+safe\n*** Add File: no-anchor\n@@ private-anchor\n+bad", 5),
        ("*** Add File: no-first\n+safe\n*** Add File: no-late\n+bad\n@@", 6),
    ];
    let inputs = [
        "*** Add File: new\n+hello",
        "*** Update File: old\n@@\n-one\n+first\n@@\n-three\n+last",
        "*** Delete File: remove", "*** Delete File: keep", "*** Update File: old\n@@\n-absent\n+bad", "*** Add File: forbidden\n+bad",
        "*** Add File: batch-add\n+new\n*** Update File: batch-add\n@@\n-new\n+after\n*** Update File: rename\n*** Move to: renamed\n@@\n-before\n+changed",
        "*** Add File: kept\n+text\n*** Update File: partial\n@@\n-first\n+changed\n@@\n-private-fragment\n+new\n*** Add File: skipped\n+bad",
        "*** Add File: denied-first\n+text\n*** Update File: partial\n*** Move to: forbidden\n@@\n-first\n+changed",
        "*** Update File: unordered\n@@\n-second\n+new\n@@\n-first\n+changed",
        "*** Add File: not-published\n+text\n*** Update File: long\n*** Replace\n原文\n*** With\n新文",
        "*** Update File: long\n==\n-原文\n+新文",
        "*** Update File: long\n-  前缀：原文，末尾。\n+  前缀：新文，末尾。",
        "*** Update File: dupe\n@@\n-old\n+new",
        "*** Update File: repeat\n@@\n second\n@@\n-old\n+new",
        "*** Add File: empty-file",
        "*** Add File: kept-anchor\n+text\n*** Update File: partial\n@@ private-anchor\n-first\n+bad",
        "*** Update File: partial\n@@\n-first\n*** End of File\n+bad",
        "*** Add File: kept-fragment\n+text\n*** Update File: partial\n-irs\n+bad",
        "*** Add File: replace\n+one\n*** Add File: replace\n+two",
        "*** Add File: denied-before-self-move\n+new\n*** Update File: partial\n*** Move to: ./partial\n@@\n-first\n+bad",
        #[cfg(unix)]
        "*** Delete File: alias-dir/delete-me\n*** Update File: alias-dir/move-me\n*** Move to: keep/moved-here\n@@\n-move\n+move",
        #[cfg(unix)]
        "*** Delete File: alias-dir/link",
        #[cfg(unix)]
        "*** Update File: alias-dir/link\n*** Move to: stolen\n@@\n-safe\n+wrong",
        #[cfg(target_os = "macos")]
        tmp_delete.as_str(),
        extra_marker,
        invalid_markers[0].0,
        invalid_markers[1].0,
        invalid_markers[2].0,
    ];
    let mut calls: Vec<_> = inputs.iter().map(|s| ("apply_patch",json!(format!("*** Begin Patch\n{s}\n*** End Patch")))).collect();
    for case in CODEX_CASES {
        let dir = work.join(case.name);
        fs::create_dir(&dir).unwrap();
        for (name, text) in case.before {
            let path = dir.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        }
        // Give every upstream fixture an isolated directory without changing its patch lines.
        let patch = ["Add File: ", "Delete File: ", "Update File: ", "Move to: "].iter()
            .fold(case.patch.to_owned(), |s, marker| s.replace(marker, &format!("{marker}{}/",case.name)));
        calls.push(("apply_patch",json!(patch)));
    }
    let model = Model::start(calls).await;
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Write"]},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses","base_url":model.base_url,"max_retries":0}],
        "devices":{"list":[{"id":"fixture-device","type":"local","root":work}]},
        "workspaces":{"active":"ws","list":[{"id":"ws","path":work,"device":"fixture-device"}]},
        "permission":{"preset":"workspace_default","rules":[{"tools":"Write","decision":"deny","match":{"path_matches":"forbidden"}}]},
    });
    let receipt = engine.post("/sessions/inputs/submit", Some(&token), json!({"session_id":session,"request_id":"patch",
        "input":{"kind":"message","text":"Apply the fixture patches"},"config":config})).await;
    assert_eq!(receipt["status"], "accepted");
    let database = root.join("fixture.db");
    let db = rusqlite::Connection::open_with_flags(&database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    timeout(BUDGET, async {
        while !db.query_row("SELECT EXISTS(SELECT 1 FROM journal WHERE type='run.ended')", [], |r|r.get::<_,bool>(0)).unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    let seen = model.seen.lock().await;
    let tools = seen[0]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "apply_patch");
    assert_eq!(tools[0]["type"], "custom");
    assert_eq!(tools[0]["format"]["syntax"], "lark");
    assert_eq!(tools[0]["description"], "The `apply_patch` tool can be used to edit files. This is a FREEFORM tool, so do not wrap the patch in JSON.");
    assert_eq!(tools[0]["format"]["definition"],include_str!("../src/device_tools/patch/apply_patch.lark"));
    assert!(tools[0].get("parameters").is_none());
    assert_eq!(seen[1]["tools"], seen[0]["tools"]);
    let history = seen[1]["input"].as_array().unwrap();
    let internal: String = db.query_row(
        "SELECT json_extract(content, '$.name') FROM journal WHERE type='tool.dispatched' AND call_id='fc-0'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(internal, "apply_patch");
    for (i, patch) in inputs.iter().enumerate() {
        let id = format!("fc-{i}");
        let row = ended_row(&database, session, &id);
        assert!(history.iter().any(|entry| entry["type"] == "custom_tool_call" && entry["name"] == "apply_patch" && entry["call_id"] == id
            && entry["input"] == format!("*** Begin Patch\n{patch}\n*** End Patch")));
        assert!(history.iter().any(|entry| entry["type"] == "custom_tool_call_output" && entry["call_id"] == id));
        let changes = &row["file_changes"];
        if i < 3 {
            assert_eq!(row["outcome"], "completed", "{row}");
            assert_eq!(row["file_change"]["change"], ["created","modified","deleted"][i]);
        } else if i == 6 || i == 19 {
            assert_eq!(row["outcome"], "completed", "{row}");
            let expected = if i == 6 { vec!["created","modified","moved"] } else { vec!["created","modified"] };
            assert_eq!(changes.as_array().unwrap().len(), expected.len());
            for (j, kind) in expected.iter().enumerate() {
                assert_eq!(changes[j]["change"], *kind);
                assert_eq!(changes[j]["outcome"], "completed");
                assert!(changes[j]["uri"].as_str().unwrap().starts_with("file://fixture-device/"));
            }
            if i == 6 {
                assert_eq!(changes[2]["added"], 1);
                assert_eq!(changes[2]["removed"], 1);
                assert!(changes[2]["from_path"].as_str().unwrap().ends_with("/rename"));
            }
        } else if matches!(i,7|16|18) {
            assert_eq!(row["outcome"], "failed", "{row}");
            assert_eq!(changes[0]["outcome"], "completed");
            assert_eq!(changes[1]["outcome"], "failed");
            if i==7 { assert_eq!(changes[2]["outcome"], "skipped"); }
            let message = row["message"]["content"].as_str().unwrap();
            assert!(message.contains("file 2/") && message.contains(if i==7 {"hunk 2/2"} else {"hunk 1/1"}),"{message}");
            assert!(!message.contains("private-") && !message.contains("No changes applied"));
            assert!(history.iter().any(|entry| entry["type"] == "custom_tool_call_output" && entry["call_id"] == id
                && entry["output"].as_str().is_some_and(|output| output.contains("file 2/"))));
        } else if matches!(i,12..=15) {
            assert_eq!(row["outcome"], "completed", "{row}");
            if i != 15 { assert_eq!(row["file_change"]["added"], 1); assert_eq!(row["file_change"]["removed"], 1); }
        } else if *patch == extra_marker {
            assert_eq!(row["outcome"], "completed", "{row}");
            assert_eq!(changes[0]["added"], 2);
            assert_eq!(changes[1]["added"], 1);
            assert_eq!(fs::read_to_string(work.join("marker-a")).unwrap(), "@@\n\n");
            assert_eq!(fs::read_to_string(work.join("marker-b")).unwrap(), "hello\n");
        } else if let Some((_, line)) = invalid_markers.iter().find(|(input, _)| input == patch) {
            assert_eq!(row["outcome"], "failed");
            assert!(row.get("file_changes").is_none() && row.get("file_change").is_none());
            let message = row["message"]["content"].as_str().unwrap();
            assert!(message.contains(&format!("patch line {line}:")) && message.contains("+@@"));
            assert!(!message.contains("private-anchor"));
            assert!(history.iter().any(|entry| entry["type"] == "custom_tool_call_output" && entry["call_id"] == id
                && entry["output"].as_str().is_some_and(|output| output.contains("+@@"))));
            for path in ["no-first", "no-double", "no-anchor", "no-late"] {
                assert!(!work.join(path).exists(), "{path}");
            }
        } else if patch.starts_with("*** Delete File: alias-dir/delete-me") {
            assert_eq!(row["outcome"], "completed", "{row}");
            assert_eq!(changes[0]["path"], json!(work.join("keep/delete-me")));
            assert_eq!(changes[1]["from_path"], json!(work.join("keep/move-me")));
            assert_eq!(fs::read_to_string(work.join("keep/moved-here")).unwrap(), "move\n");
            assert!(!work.join("keep/delete-me").exists());
        } else if patch.starts_with("*** Delete File: /tmp/") {
            assert_eq!(row["outcome"], "completed", "{row}");
            assert_eq!(row["file_change"]["path"], json!(work.join("temp-item")));
            assert!(!work.join("temp-item").exists());
        } else {
            assert_ne!(row["outcome"], "completed", "{row}");
            assert!(row.get("file_change").is_none() && row.get("file_changes").is_none());
            if matches!(i,10|11|17) {
                assert!(row["message"]["content"].as_str().unwrap().contains("patch line"));
            }
            if i == 8 { assert_eq!(row["outcome"], "denied"); }
        }
    }
    drop(seen);
    for (path, expected) in [("new","hello\n"),("old","first\ntwo\nlast\n"),("keep/note","safe"),
        ("batch-add","after\n"),("renamed","changed\n"),("kept","text\n"),("kept-anchor","text\n"),
        ("kept-fragment","text\n"),("partial","first\nsecond\n"),("dupe","new\nold\n"),("repeat","first\nold\nsecond\nnew\n"),
        ("unordered","first\nsecond\n"),("long","  前缀：新文，末尾。\r\n"),("replace","two\n"),("empty-file","")] {
        assert_eq!(fs::read_to_string(work.join(path)).unwrap(), expected, "{path}");
    }
    for path in ["remove","forbidden","rename","skipped","denied-first","not-published","stolen","denied-before-self-move"] {
        assert!(!work.join(path).exists(),"{path}");
    }
    for (i,case) in CODEX_CASES.iter().enumerate() {
        let row = ended_row(&database,session,&format!("fc-{}",i+inputs.len()));
        assert_eq!(row["outcome"] == "completed", case.success, "{}: {row}",case.name);
        let dir = work.join(case.name);
        let mut actual = Vec::new();
        collect_files(&dir,&dir,&mut actual);
        actual.sort();
        assert_eq!(actual,case.after.iter().map(|(p,s)|(p.to_string(),s.to_string())).collect::<Vec<_>>(),"{}",case.name);
        if case.name.starts_with("011_") {assert_eq!(row["file_change"]["change"],"modified");}
        if case.name.starts_with("015_") {assert_eq!(row["file_changes"][0]["outcome"],"completed");assert_eq!(row["file_changes"][1]["outcome"],"failed");}
    }
    let run_id: String = db.query_row("SELECT run_id FROM journal WHERE type='run.ended'", [], |r|r.get(0)).unwrap();
    let timeline = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session,"run_id":run_id})).await;
    let batch = timeline["items"].as_array().unwrap().iter().find(|item| item["call_id"] == "fc-6").unwrap();
    assert_eq!(batch["file_changes"], ended_row(&database, session, "fc-6")["file_changes"]);
    assert!(batch.get("resolved_file").is_none());
    engine.stop().await;
}

fn collect_files(root:&Path,dir:&Path,out:&mut Vec<(String,String)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path=entry.unwrap().path();
        if path.is_dir() { collect_files(root,&path,out); }
        else { out.push((path.strip_prefix(root).unwrap().to_str().unwrap().replace('\\',"/"),fs::read_to_string(path).unwrap())); }
    }
}

// OpenAI Codex c38deaad, Apache-2.0. Adapted from tests/fixtures/scenarios:
// embed the exact UTF-8 bytes (including CRLF and missing final newlines) in isolated cases.
struct CodexCase {
    name: &'static str,
    before: &'static [(&'static str,&'static str)],
    patch: &'static str,
    after: &'static [(&'static str,&'static str)],
    success: bool,
}
const CODEX_CASES: &[CodexCase] = &[
    CodexCase { name: "001_add_file", success: true,
        before: &[],
        patch: "*** Begin Patch\n*** Add File: bar.md\n+This is a new file\n*** End Patch\n",
        after: &[("bar.md", "This is a new file\n")],
    },
    CodexCase { name: "002_multiple_operations", success: true,
        before: &[("delete.txt", "obsolete\n"), ("modify.txt", "line1\nline2\n")],
        patch: "*** Begin Patch\n*** Add File: nested/new.txt\n+created\n*** Delete File: delete.txt\n*** Update File: modify.txt\n@@\n-line2\n+changed\n*** End Patch\n",
        after: &[("modify.txt", "line1\nchanged\n"), ("nested/new.txt", "created\n")],
    },
    CodexCase { name: "003_multiple_chunks", success: true,
        before: &[("multi.txt", "line1\nline2\nline3\nline4\n")],
        patch: "*** Begin Patch\n*** Update File: multi.txt\n@@\n-line2\n+changed2\n@@\n-line4\n+changed4\n*** End Patch\n",
        after: &[("multi.txt", "line1\nchanged2\nline3\nchanged4\n")],
    },
    CodexCase { name: "004_move_to_new_directory", success: true,
        before: &[("old/name.txt", "old content\n"), ("old/other.txt", "unrelated file\n")],
        patch: "*** Begin Patch\n*** Update File: old/name.txt\n*** Move to: renamed/dir/name.txt\n@@\n-old content\n+new content\n*** End Patch\n",
        after: &[("old/other.txt", "unrelated file\n"), ("renamed/dir/name.txt", "new content\n")],
    },
    CodexCase { name: "005_rejects_empty_patch", success: false,
        before: &[("foo.txt", "stable\n")],
        patch: "*** Begin Patch\n*** End Patch\n",
        after: &[("foo.txt", "stable\n")],
    },
    CodexCase { name: "006_rejects_missing_context", success: false,
        before: &[("modify.txt", "line1\nline2\n")],
        patch: "*** Begin Patch\n*** Update File: modify.txt\n@@\n-missing\n+changed\n*** End Patch\n",
        after: &[("modify.txt", "line1\nline2\n")],
    },
    CodexCase { name: "007_rejects_missing_file_delete", success: false,
        before: &[("foo.txt", "stable\n")],
        patch: "*** Begin Patch\n*** Delete File: missing.txt\n*** End Patch\n",
        after: &[("foo.txt", "stable\n")],
    },
    CodexCase { name: "008_rejects_empty_update_hunk", success: false,
        before: &[("foo.txt", "stable\n")],
        patch: "*** Begin Patch\n*** Update File: foo.txt\n*** End Patch\n",
        after: &[("foo.txt", "stable\n")],
    },
    CodexCase { name: "009_requires_existing_file_for_update", success: false,
        before: &[("foo.txt", "stable\n")],
        patch: "*** Begin Patch\n*** Update File: missing.txt\n@@\n-old\n+new\n*** End Patch\n",
        after: &[("foo.txt", "stable\n")],
    },
    CodexCase { name: "010_move_overwrites_existing_destination", success: true,
        before: &[("old/name.txt", "from\n"), ("old/other.txt", "unrelated file\n"), ("renamed/dir/name.txt", "existing\n")],
        patch: "*** Begin Patch\n*** Update File: old/name.txt\n*** Move to: renamed/dir/name.txt\n@@\n-from\n+new\n*** End Patch\n",
        after: &[("old/other.txt", "unrelated file\n"), ("renamed/dir/name.txt", "new\n")],
    },
    CodexCase { name: "011_add_overwrites_existing_file", success: true,
        before: &[("duplicate.txt", "old content\n")],
        patch: "*** Begin Patch\n*** Add File: duplicate.txt\n+new content\n*** End Patch\n",
        after: &[("duplicate.txt", "new content\n")],
    },
    CodexCase { name: "012_delete_directory_fails", success: false,
        before: &[("dir/foo.txt", "stable\n")],
        patch: "*** Begin Patch\n*** Delete File: dir\n*** End Patch\n",
        after: &[("dir/foo.txt", "stable\n")],
    },
    CodexCase { name: "013_rejects_invalid_hunk_header", success: false,
        before: &[("foo.txt", "stable\n")],
        patch: "*** Begin Patch\n*** Frobnicate File: foo\n*** End Patch\n",
        after: &[("foo.txt", "stable\n")],
    },
    CodexCase { name: "014_update_file_appends_trailing_newline", success: true,
        before: &[("no_newline.txt", "no newline at end\n")],
        patch: "*** Begin Patch\n*** Update File: no_newline.txt\n@@\n-no newline at end\n+first line\n+second line\n*** End Patch\n",
        after: &[("no_newline.txt", "first line\nsecond line\n")],
    },
    CodexCase { name: "015_failure_after_partial_success_leaves_changes", success: false,
        before: &[],
        patch: "*** Begin Patch\n*** Add File: created.txt\n+hello\n*** Update File: missing.txt\n@@\n-old\n+new\n*** End Patch\n",
        after: &[("created.txt", "hello\n")],
    },
    CodexCase { name: "016_pure_addition_update_chunk", success: true,
        before: &[("input.txt", "line1\nline2\n")],
        patch: "*** Begin Patch\n*** Update File: input.txt\n@@\n+added line 1\n+added line 2\n*** End Patch\n",
        after: &[("input.txt", "line1\nline2\nadded line 1\nadded line 2\n")],
    },
    CodexCase { name: "017_whitespace_padded_hunk_header", success: true,
        before: &[("foo.txt", "old\n")],
        patch: "*** Begin Patch\n  *** Update File: foo.txt\n@@\n-old\n+new\n*** End Patch\n",
        after: &[("foo.txt", "new\n")],
    },
    CodexCase { name: "018_whitespace_padded_patch_markers", success: true,
        before: &[("file.txt", "one\n")],
        patch: " *** Begin Patch\n*** Update File: file.txt\n@@\n-one\n+two\n*** End Patch \n",
        after: &[("file.txt", "two\n")],
    },
    CodexCase { name: "019_unicode_simple", success: true,
        before: &[("foo.txt", "line1\nnaïve café\nline3\n")],
        patch: "*** Begin Patch\n*** Update File: foo.txt\n@@\n line1\n-naïve café\n+naïve café ✅\n*** End Patch\n",
        after: &[("foo.txt", "line1\nnaïve café ✅\nline3\n")],
    },
    CodexCase { name: "020_delete_file_success", success: true,
        before: &[("keep.txt", "keep\n"), ("obsolete.txt", "obsolete\n")],
        patch: "*** Begin Patch\n*** Delete File: obsolete.txt\n*** End Patch\n",
        after: &[("keep.txt", "keep\n")],
    },
    CodexCase { name: "020_whitespace_padded_patch_marker_lines", success: true,
        before: &[("file.txt", "one\n")],
        patch: "*** Begin Patch \n*** Update File: file.txt\n@@\n-one\n+two\n *** End Patch\n",
        after: &[("file.txt", "two\n")],
    },
    CodexCase { name: "021_update_file_deletion_only", success: true,
        before: &[("lines.txt", "line1\nline2\nline3\n")],
        patch: "*** Begin Patch\n*** Update File: lines.txt\n@@\n line1\n-line2\n line3\n*** End Patch\n",
        after: &[("lines.txt", "line1\nline3\n")],
    },
    CodexCase { name: "022_update_file_end_of_file_marker", success: true,
        before: &[("tail.txt", "first\nsecond\n")],
        patch: "*** Begin Patch\n*** Update File: tail.txt\n@@\n first\n-second\n+second updated\n*** End of File\n*** End Patch\n",
        after: &[("tail.txt", "first\nsecond updated\n")],
    },
    CodexCase { name: "023_preserves_crlf_line_endings", success: true,
        before: &[("lines.txt", "one\r\ntwo\r\nthree\r\n")],
        patch: "*** Begin Patch\n*** Update File: lines.txt\n@@\n-one\n+ONE\n two\n+between\n three\n*** End Patch\n",
        after: &[("lines.txt", "ONE\r\ntwo\r\nbetween\r\nthree\r\n")],
    },
    CodexCase { name: "024_preserves_mixed_line_endings", success: true,
        before: &[("lines.txt", "one\r\ntwo\rthree\nfour\r\n")],
        patch: "*** Begin Patch\n*** Update File: lines.txt\n@@\n one\n two\n-three\n+THREE\n four\n*** End Patch\n",
        after: &[("lines.txt", "one\r\ntwo\rTHREE\r\nfour\r\n")],
    },
];
