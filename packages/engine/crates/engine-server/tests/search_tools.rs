//! Glob and Grep run over the Device search primitives and their `path`
//! argument is the only thing a permission rule's `path_matches` looks at
//! (TL-15, PM-02): a rule hits or misses by the declared search start alone.
//! A pattern that merely mentions a ruled directory is not a path, and an
//! omitted `path` starts the scan at the active workspace without feeding the
//! matcher. Results carry line-level hits and partiality markers.
//!
//! @scenario search-path-permission@2ca18c5cc4dc9457
//! @proves TL-15 PM-02

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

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
const PRODUCT: &str = "fixture-search-tools";

struct Engine {
    child: Child,
    base_url: String,
    http: Client,
}

impl Engine {
    async fn start(root: &Path) -> Self {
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
                        "operations":["file.stat","file.read","file.write","file.list","glob","search"],
                        "read_roots":[root], "write_roots":[root],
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
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear()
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

/// The declared parameter order reaches the model: `path` is announced before
/// `pattern` for both search tools (TL-15), and neither names the start `root`.
fn declaration_order(model_request: &Value) {
    let tools = model_request["tools"].as_array().expect("tool list");
    for name in ["Glob", "Grep"] {
        let tool = tools
            .iter()
            .find(|tool| tool["name"] == json!(name))
            .unwrap_or_else(|| panic!("{name} must be declared to the model"));
        let properties = tool["parameters"]["properties"].to_string();
        let path = properties.find("\"path\"").expect("path property");
        let pattern = properties.find("\"pattern\"").expect("pattern property");
        assert!(
            path < pattern,
            "{name} must declare path before pattern: {properties}"
        );
        assert!(
            !properties.contains("\"root\""),
            "{name} must not name the search start root: {properties}"
        );
    }
}

/// The model request's own copy of one tool's published parameter schema. The
/// red test below judges the call against what the model was shown, never
/// against a schema written in the test.
fn published_schema(model_request: &Value, name: &str) -> Value {
    let tool = model_request["tools"]
        .as_array()
        .expect("tool list")
        .iter()
        .find(|tool| tool["name"] == json!(name))
        .unwrap_or_else(|| panic!("{name} must be declared to the model"));
    tool["parameters"].clone()
}

/// The verbatim tool body received by the model.
fn tool_result_text(model_request: &Value, call_id: &str) -> String {
    let output = model_request["input"]
        .as_array()
        .expect("model input")
        .iter()
        .find(|item| item["type"] == "function_call_output" && item["call_id"] == call_id)
        .and_then(|item| item["output"].as_str())
        .unwrap_or_else(|| panic!("model received the result of {call_id}"));
    output
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .and_then(|body| body.strip_suffix("</tool-result>"))
        .unwrap_or_else(|| panic!("a text tool result is wrapped in <tool-result>: {output}"))
        .to_owned()
}

/// One TL-31 diagnostic: a line of its own that names the parameter, the JSON
/// Schema keyword that was not met, and what to do about it. How the path is
/// spelled (`$["x"]`, `arguments.x`, `x`) and how the correction reads are the
/// implementation's; naming the parameter and the keyword is the contract.
fn assert_diagnostic<'a>(text: &'a str, parameter: &str, keyword: &str) -> &'a str {
    let matching: Vec<&'a str> = text
        .lines()
        .filter(|line| line.contains(parameter) && line.contains(keyword))
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "`{parameter}` must carry exactly one `{keyword}` diagnostic, got: {text}"
    );
    // Something has to follow the keyword: what the schema requires. The first
    // occurrence is the keyword's own position; a correction that repeats the
    // word (`a value of type "integer"`) must not be mistaken for it.
    let line = matching[0];
    let after = line.find(keyword).map(|at| line[at + keyword.len()..].trim());
    assert!(
        after.is_some_and(|rest| rest.trim_start_matches(|c: char| !c.is_alphanumeric()).len() >= 3),
        "the `{parameter}` `{keyword}` diagnostic must say what is required: {text}"
    );
    line
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
// @scenario file-tool-real-paths@99a8eaf9705f635a
// @scenario device-search-hardening@31e27a906b30f540
async fn search_path_rules_match_only_the_declared_start() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let hidden = root.join("hidden");
    let open = root.join("open");
    fs::create_dir_all(&hidden).unwrap();
    fs::create_dir_all(&open).unwrap();
    fs::write(hidden.join("secret.txt"), "SENTINEL hidden\n").unwrap();
    fs::write(open.join("code.txt"), "SENTINEL open\n").unwrap();
    fs::write(open.join("other.txt"), "more SENTINEL here\n").unwrap();

    let engine = Engine::start(&root).await;
    let token = engine.register().await;
    let created = engine
        .post(
            "/sessions/create",
            Some(&token),
            json!({"main_agent_id":"m","request_id":"fixture-session"}),
        )
        .await;

    // The rule names the search start only: `path` inside `hidden` hits it, the
    // same expression from `open` does not, and an omitted `path` never feeds
    // the pattern text to the matcher.
    let calls: Vec<(&'static str, Value)> = vec![
        ("Glob", json!({"path":"hidden", "pattern":"**/*.txt"})),
        ("Grep", json!({"path":"hidden", "pattern":"SENTINEL"})),
        ("Glob", json!({"path":"open", "pattern":"**/*.txt"})),
        ("Grep", json!({"path":"open", "pattern":"SENTINEL"})),
        ("Grep", json!({"path":"open", "pattern":"SENTINEL", "head_limit":1})),
        ("Glob", json!({"pattern":"**/hidden/*.txt"})),
        ("Grep", json!({"pattern":"SENTINEL"})),
    ];
    let model = Model::start(calls).await;
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Glob","Grep"]},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
            "base_url":model.base_url,"max_retries":0,"input_types":["text/plain"]}],
        "devices":{"list":[{"id":"fixture-device","type":"local","root":root}]},
        "workspaces":{"active":"ws-1","list":[
            {"id":"ws-1","path":root,"device":"fixture-device"},
        ]},
        "permission":{"presence":"unattended","attitude":"cautious","description":"Use the fixture",
            "paths":{"write":{"allow":[root.to_str()]},"read":{"deny":[]}},
            "rules":[
                {"tools":"Glob","match":{"path_matches":"**/hidden"},"decision":"deny","reason":"hidden glob"},
                {"tools":"Grep","match":{"path_matches":"**/hidden"},"decision":"deny","reason":"hidden grep"},
                {"tools":"*","agents":"*","decision":"allow"},
            ]},
    });
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            Some(&token),
            json!({
                "session_id":created["session_id"], "request_id":"fixture-search-tools",
                "input":{"kind":"message","text":"Use the fixture tools"},
                "config":config,
            }),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"fixture-search-tools"}));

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

    // A declared start inside the ruled directory is named by the rule; the
    // same expression from an allowed start runs to completion.
    let denied_glob = row("fc-0");
    assert_eq!(denied_glob["outcome"], "denied", "{denied_glob}");
    assert_eq!(denied_glob["deny_basis"]["source"], "rule");
    assert_eq!(denied_glob["deny_basis"]["rule_index"], json!(0));
    let denied_grep = row("fc-1");
    assert_eq!(denied_grep["outcome"], "denied", "{denied_grep}");
    assert_eq!(denied_grep["deny_basis"]["source"], "rule");
    assert_eq!(denied_grep["deny_basis"]["rule_index"], json!(1));

    // Hits are line-level for Grep and path-level for Glob, relative to the
    // workspace view.
    let glob = row("fc-2");
    assert_eq!(glob["outcome"], "completed", "{glob}");
    let glob_text = glob["message"]["content"].as_str().unwrap();
    assert!(glob_text.contains("open/code.txt"), "{glob_text}");
    assert!(glob_text.contains("open/other.txt"), "{glob_text}");
    let grep = row("fc-3");
    assert_eq!(grep["outcome"], "completed", "{grep}");
    let grep_text = grep["message"]["content"].as_str().unwrap();
    assert!(
        grep_text.contains("open/code.txt:1:SENTINEL open"),
        "{grep_text}"
    );

    // Partiality is declared: the hit cap leaves the rest unreported.
    let partial = row("fc-4");
    assert_eq!(partial["outcome"], "completed", "{partial}");
    let partial_text = partial["message"]["content"].as_str().unwrap();
    assert!(partial_text.contains("head_limit=1"), "{partial_text}");

    // An omitted path starts at the workspace and the pattern text never
    // triggers the rule: the scan completes and may even surface the directory
    // the pattern mentions.
    let pattern_only_glob = row("fc-5");
    assert_eq!(pattern_only_glob["outcome"], "completed", "{pattern_only_glob}");
    let pattern_only_text = pattern_only_glob["message"]["content"].as_str().unwrap();
    assert!(pattern_only_text.contains("hidden/secret.txt"), "{pattern_only_text}");
    let pattern_only_grep = row("fc-6");
    assert_eq!(pattern_only_grep["outcome"], "completed", "{pattern_only_grep}");
    let pattern_only_grep_text = pattern_only_grep["message"]["content"].as_str().unwrap();
    assert!(
        pattern_only_grep_text.contains("open/code.txt:1:SENTINEL open"),
        "{pattern_only_grep_text}"
    );

    // The declared parameter order reaches the model (TL-15).
    {
        let seen = model.seen.lock().await;
        assert_eq!(seen.len(), 2, "the fixture Run must reach a second turn");
        declaration_order(&seen[0]);
        drop(seen);
    }

    engine.stop().await;
}

/// TL-31 for a built-in file tool: one call whose ordinary arguments break
/// several published-schema constraints at once must end `invalid_params`
/// before dispatch, and the model must receive every violation as its own
/// path + keyword line. The fixture keeps one valid call in the same batch so
/// a red here cannot be a broken Device or model path.
///
/// This guards against returning a permission denial with a generic message
/// for arguments that violate the published schema.
// @proves TL-31
// @scenario tool-schema-diagnostics@8ab49bc93b4862d5
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn a_grep_call_breaking_several_schema_rules_is_refused_with_every_diagnostic() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let workspace = root.join("workspace");
    fs::create_dir(&workspace).unwrap();
    fs::write(workspace.join("code.txt"), "SENTINEL open\n").unwrap();

    let engine = Engine::start(&root).await;
    let token = engine.register().await;
    let created = engine
        .post(
            "/sessions/create",
            Some(&token),
            json!({"main_agent_id":"m","request_id":"fixture-session"}),
        )
        .await;

    // `fc-0`: one call that breaks five published-schema constraints over four
    // parameters (additionalProperties is NOT among the faults: no extra
    // property is declared). `path` and `case_insensitive` are the wrong type;
    // `head_limit` is fractional and below the published minimum;
    // `output_mode` is outside its enum. All of it is well formed
    // JSON, so nothing here is a decoding error. `pattern` is valid, so
    // `required` is not among the faults. `fc-1`: the valid control call.
    let calls: Vec<(&'static str, Value)> = vec![
        (
            "Grep",
            json!({
                "path":7,
                "pattern":"SENTINEL",
                "output_mode":"lines",
                "head_limit":-0.5,
                "case_insensitive":0,
            }),
        ),
        ("Glob", json!({"pattern":"**/*.txt"})),
    ];
    let model = Model::start(calls).await;
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Glob","Grep"]},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
            "base_url":model.base_url,"max_retries":0,"input_types":["text/plain"]}],
        "devices":{"list":[{"id":"fixture-device","type":"local","root":workspace}]},
        "workspaces":{"active":"ws-1","list":[
            {"id":"ws-1","path":workspace,"device":"fixture-device"},
        ]},
        "permission":{"presence":"unattended","attitude":"cautious","description":"Use the fixture",
            "paths":{"write":{"allow":[workspace.to_str()]},"read":{"deny":[]}},
            "rules":[{"tools":"*","agents":"*","decision":"allow"}]},
    });
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            Some(&token),
            json!({
                "session_id":created["session_id"], "request_id":"fixture-argument-schema",
                "input":{"kind":"message","text":"Use the fixture tools"},
                "config":config,
            }),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"fixture-argument-schema"}));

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

    // The expectations come from the schema the model was shown.
    let seen = model.seen.lock().await;
    assert_eq!(seen.len(), 2, "the fixture Run must reach a second turn");
    let schema = published_schema(&seen[0], "Grep");
    let properties = schema["properties"].as_object().expect("Grep properties");
    assert_eq!(
        properties["head_limit"]["type"], json!("integer"),
        "the published schema must declare head_limit as an integer: {schema}"
    );
    assert!(
        properties["head_limit"]["minimum"].is_u64(),
        "the published schema must bound head_limit below: {schema}"
    );
    assert_eq!(schema["additionalProperties"], json!(false));
    assert!(
        properties.get("case_insensitive").is_some_and(|field| field["type"] == json!("boolean")),
        "the published schema must declare case_insensitive as a boolean: {schema}"
    );
    let head_limit_minimum = properties["head_limit"]["minimum"].as_u64().unwrap();

    // The refused call: invalid_params, and not a permission denial.
    let refused = row("fc-0");
    assert_eq!(refused["outcome"], "failed", "{refused}");
    assert_eq!(refused["message"]["outcome"], "invalid_params", "{refused}");
    assert!(
        refused.get("deny_basis").is_none(),
        "an argument fault is not a permission decision: {refused}"
    );

    // Every violation is its own line: parameter, keyword, and a correction.
    let text = tool_result_text(&seen[1], "fc-0");
    let mut lines = Vec::new();
    lines.push(assert_diagnostic(&text, "path", "type"));
    lines.push(assert_diagnostic(&text, "output_mode", "enum"));
    lines.push(assert_diagnostic(&text, "head_limit", "type"));
    let minimum_line = assert_diagnostic(&text, "head_limit", "minimum");
    lines.push(minimum_line);
    lines.push(assert_diagnostic(&text, "case_insensitive", "type"));
    // Five faults, five distinct lines: one per violated constraint, including
    // the two on the same parameter.
    lines.sort_unstable();
    lines.dedup();
    assert_eq!(lines.len(), 5, "each violated constraint is its own line: {text}");
    // The correction for the numeric bound states the bound itself, which is a
    // schema declaration and exactly what the model needs to fix the call.
    assert!(
        minimum_line.contains(&head_limit_minimum.to_string()),
        "the correction must state the published minimum {head_limit_minimum}: {text}"
    );
    assert!(
        text.contains("not dispatched"),
        "the body must say the call was not dispatched: {text}"
    );
    // TL-31: the body does not echo the arguments. The two input values with
    // a distinctive spelling are the probes; a bare number is too common a
    // substring to forbid.
    assert!(
        !text.contains("-0.5") && !text.contains("\"lines\""),
        "the body must not echo the rejected values: {text}"
    );

    // Zero file dispatch for the refused call. The journal fact is the
    // authority: only an allowed call gets a `tool.dispatched` row, so the
    // control call must be the only one. The disk is the backstop: a refused
    // search reads nothing and writes nothing, so the workspace still holds
    // exactly the one file the fixture put there.
    {
        let db = rusqlite::Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let dispatches: Vec<String> = db
            .prepare("SELECT call_id FROM journal WHERE type='tool.dispatched' ORDER BY seq")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            dispatches.as_slice(),
            ["fc-1"],
            "only the valid control call may be dispatched: {dispatches:?}"
        );
    }
    let entries: Vec<_> = fs::read_dir(&workspace)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(entries, ["code.txt"], "a refused search must leave the workspace as it found it");
    assert_eq!(fs::read_to_string(workspace.join("code.txt")).unwrap(), "SENTINEL open\n");

    // The control call still runs to completion through the same Device.
    let control = row("fc-1");
    assert_eq!(control["outcome"], "completed", "{control}");
    assert!(
        control["message"]["content"]
            .as_str()
            .unwrap()
            .contains("code.txt"),
        "{control}"
    );
    drop(seen);

    engine.stop().await;
}
