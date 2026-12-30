//! CF-30: model output (answer text, visible thinking, tool-call argument display) is masked
//! with the CF-29 sealed values plus the optional declared `model_output_redaction` terms.
//! These run the real Engine + local Rust Device; the mock model splits terms across deltas
//! to prove the live hold-back, and the durable journal keeps the original model text.

use super::*;
use futures_util::{FutureExt, StreamExt};

const TERM: &str = "项目青竹";

/// Collect the durable public surfaces of one finished run: the public timeline
/// cards and the raw journal model message (which keeps the original text).
struct Surfaces {
    timeline: Value,
    journal_reply: Value,
}

async fn collect(engine: &Engine, session: &str, db: &Connection) -> Surfaces {
    // A tool proposal is also a model.call. Its presence does not mean the
    // follow-up answer has been committed yet, even after tool.ended.
    let journal_reply = until(|| {
        let mut statement = db.prepare(
            "SELECT m.content FROM journal m
             WHERE m.session_id = ?1 AND m.agent_id = 'm' AND m.type = 'model.call'
               AND EXISTS (SELECT 1 FROM journal e WHERE e.session_id = m.session_id
                   AND e.agent_id = m.agent_id AND e.run_id = m.run_id AND e.type = 'run.ended')
             ORDER BY m.seq",
        ).unwrap();
        let rows: Vec<Value> = statement.query_map([session], |r| r.get::<_, String>(0))
            .unwrap().map(|row| serde_json::from_str(&row.unwrap()).unwrap()).collect();
        rows.into_iter().find_map(|row| row.get("message").cloned())
    }).await;
    let timeline = engine.post("/sessions/timeline/read",
        json!({"session_id":session,"agent_id":"m","expand_recent":1})).await;
    // Subscribe after the run: the opening snapshot carries the committed cards, and the
    // live document is empty (the attempt retired). For the live-arm assertions the caller
    // subscribes before the run instead; here we only need the durable public surfaces.
    Surfaces { timeline, journal_reply }
}

/// Fold one SSE frame into the per-channel live text accumulators.
fn fold_live(kind: &str, data: &Value, text: &mut String, thinking: &mut String, arguments: &mut String) {
    fn apply(key: &str, value: &str, append: bool, text: &mut String, thinking: &mut String, arguments: &mut String) {
        let target = if key.contains(":text") {
            text
        } else if key.contains(":thinking") {
            thinking
        } else if key.starts_with("live:tool_call:") {
            arguments
        } else {
            return;
        };
        if append {
            target.push_str(value);
        } else {
            *target = value.to_owned();
        }
    }
    match kind {
        "live_snapshot" => {
            if let Some(items) = data["items"].as_array() {
                for item in items {
                    let key = item["item_id"].as_str().unwrap_or("");
                    let value = item.get("text").and_then(Value::as_str)
                        .or_else(|| item.get("arguments").and_then(Value::as_str))
                        .unwrap_or("");
                    apply(key, value, false, text, thinking, arguments);
                }
            }
        }
        "live" => {
            let op = data.get("op").and_then(Value::as_object);
            if let Some(item) = op.and_then(|op| op.get("put")).and_then(|put| put.get("item")).and_then(Value::as_object) {
                let key = item["item_id"].as_str().unwrap_or("");
                let value = item.get("text").and_then(Value::as_str)
                    .or_else(|| item.get("arguments").and_then(Value::as_str))
                    .unwrap_or("");
                apply(key, value, false, text, thinking, arguments);
            } else if let Some(append) = op.and_then(|op| op.get("append")).and_then(Value::as_object) {
                let key = append["key"].as_str().unwrap_or("");
                apply(key, append["text"].as_str().unwrap_or(""), true, text, thinking, arguments);
            }
        }
        _ => {}
    }
}

struct Sse {
    bytes: futures_util::stream::BoxStream<'static, Result<Bytes, reqwest::Error>>,
    pending: Vec<u8>,
}

impl Sse {
    async fn open(engine: &Engine, session: &str) -> Self {
        let opening = engine.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":"m"})).await;
        let response = engine.client.post(format!("{}/sessions/updates/subscribe", engine.endpoint))
            .bearer_auth(&engine.token)
            .json(&json!({"session_id":session,"agent_id":"m","observation_cursor":opening["observation_cursor"]}))
            .send().await.unwrap().error_for_status().unwrap();
        Self { bytes: response.bytes_stream().boxed(), pending: Vec::new() }
    }

    async fn next(&mut self) -> (String, Value) {
        loop {
            if let Some(end) = self.pending.windows(2).position(|bytes| bytes == b"\n\n") {
                let frame = self.pending.drain(..end + 2).collect::<Vec<_>>();
                let text = String::from_utf8(frame).unwrap();
                if let (Some(kind), Some(data)) = (
                    text.lines().find_map(|line| line.strip_prefix("event: ")),
                    text.lines().find_map(|line| line.strip_prefix("data: ")),
                ) {
                    return (kind.to_owned(), serde_json::from_str(data).unwrap());
                }
            } else {
                let chunk = self.bytes.next().await.expect("observation ended early").unwrap();
                self.pending.extend_from_slice(&chunk);
            }
        }
    }
}

// Live previews retire at completion. Make the subscription ready before the
// instant mock can emit even its first delta, not merely before reading it.
async fn run_observed(engine: &Engine, model: &Model, root: &Path, cwd: &Path, request: &str) -> (String, Sse) {
    let session = engine.create_session(request).await;
    let sse = open_ready_sse(engine, &session).await;
    let receipt = engine.post("/sessions/inputs/submit", json!({
        "session_id": session, "request_id": request,
        "input": {"kind":"message", "text":"Run the fixture commands."},
        "config": step_config(&model.endpoint, root, cwd, "unattended", 0, Value::Null, json!([TERM]), Value::Null),
    })).await;
    assert_eq!(receipt, json!({"status":"accepted", "request_id": request}));
    (session, sse)
}

// @scenario model-output-redaction@beefd1e07543e210
#[tokio::test]
async fn model_text_split_across_deltas_is_masked_live_and_in_history() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    // Round 1: the answer text splits the term across two deltas ("项目青" + "竹…").
    // Round 2: a short final reply with no term.
    let model = Model::start_with_round_events(vec![
        vec![
            event("response.output_text.delta", json!({"output_index":0,"delta":"结果：项目青"})),
            event("response.output_text.delta", json!({"output_index":0,"delta":"竹完成了"})),
        ],
        vec![event("response.output_text.delta", json!({"output_index":0,"delta":"收尾"}))],
    ]).await;
    let (session, mut sse) = run_observed(&engine, &model, &root, &cwd, "model-text").await;
    let (mut text, mut thinking, mut arguments) = (String::new(), String::new(), String::new());
    timeout(DEADLINE, async {
        loop {
            let (kind, data) = sse.next().await;
            fold_live(&kind, &data, &mut text, &mut thinking, &mut arguments);
            if text.contains("完成了") {
                return;
            }
        }
    }).await.expect("the masked reply must reach the live stream");
    assert!(!text.contains(TERM), "live text carried the term: {text:?}");
    assert!(text.contains("结果：[redacted]完成了"), "live text: {text:?}");
    drop(sse);
    let db = open_db(&root);
    let surfaces = collect(&engine, &session, &db).await;
    // The public timeline cards are masked…
    let items = surfaces.timeline["items"].as_array().unwrap();
    let replies: Vec<&str> = items.iter()
        .filter(|item| item["kind"] == "assistant_message")
        .filter_map(|item| item["text"].as_str()).collect();
    assert!(replies.iter().any(|text| *text == "结果：[redacted]完成了"), "timeline: {replies:?}");
    assert!(replies.iter().all(|text| !text.contains(TERM)), "timeline carried the term: {replies:?}");
    // …while the durable journal keeps the model's original text (PV-08, tool fidelity).
    assert_eq!(surfaces.journal_reply["content"], "结果：项目青竹完成了");
    engine.stop().await;
}

// @scenario model-output-redaction@beefd1e07543e210
#[tokio::test]
async fn visible_thinking_split_across_deltas_is_masked_live() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    // The visible thinking splits the term across two reasoning deltas, then the answer.
    let model = Model::start_with_round_events(vec![
        vec![
            event("response.reasoning_summary_text.delta", json!({"output_index":0,"summary_index":0,"delta":"想想项目青"})),
            event("response.reasoning_summary_text.delta", json!({"output_index":0,"summary_index":0,"delta":"竹的事"})),
            event("response.output_text.delta", json!({"output_index":1,"delta":"好了"})),
        ],
    ]).await;
    let (_, mut sse) = run_observed(&engine, &model, &root, &cwd, "thinking").await;
    let (mut text, mut thinking, mut arguments) = (String::new(), String::new(), String::new());
    timeout(DEADLINE, async {
        loop {
            let (kind, data) = sse.next().await;
            fold_live(&kind, &data, &mut text, &mut thinking, &mut arguments);
            if thinking.contains("的事") && text.contains("好了") {
                return;
            }
        }
    }).await.expect("the masked thinking must reach the live stream");
    assert!(!thinking.contains(TERM), "live thinking carried the term: {thinking:?}");
    assert!(thinking.contains("想想[redacted]的事"), "live thinking: {thinking:?}");
    drop(sse);
    engine.stop().await;
}

// @scenario model-output-redaction@beefd1e07543e210
#[tokio::test]
async fn an_unmatched_prefix_at_settle_is_flushed_as_itself() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    // The reply ends on a true prefix of the term ("项目青") — never a complete match.
    let model = Model::start_with_round_events(vec![
        vec![event("response.output_text.delta", json!({"output_index":0,"delta":"说到项目青"}))],
    ]).await;
    let session = engine.run_with_terms(&model, &root, &cwd, "prefix", Value::Null, json!([TERM])).await;
    let db = open_db(&root);
    let surfaces = collect(&engine, &session, &db).await;
    let items = surfaces.timeline["items"].as_array().unwrap();
    let reply = items.iter().find(|item| item["kind"] == "assistant_message").unwrap();
    assert_eq!(reply["text"], "说到项目青", "an unmatched prefix must be shown as itself");
    engine.stop().await;
}

// @scenario model-output-redaction@beefd1e07543e210
#[tokio::test]
async fn tool_argument_display_is_masked_but_execution_stays_faithful() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    // The model calls Bash with the term inside the command, split across argument deltas.
    // The executed command must keep the term (it names a real file); only the display masks.
    let command = format!("printf ok > {TERM}.txt");
    let arguments = json!({"command": command}).to_string();
    let split = arguments.find("青").unwrap();
    let (head, tail) = arguments.split_at(split);
    let model = Model::start_with_round_events(vec![
        vec![
            event("response.output_item.added", json!({"output_index":0,"item":{
                "type":"function_call","id":"fc-1","call_id":"term-call","name":"Bash","arguments":""}})),
            event("response.function_call_arguments.delta", json!({"output_index":0,"item_id":"fc-1","delta":head})),
            event("response.function_call_arguments.delta", json!({"output_index":0,"item_id":"fc-1","delta":tail})),
            event("response.output_item.done", json!({"output_index":0,"item":{
                "type":"function_call","id":"fc-1","call_id":"term-call","name":"Bash","arguments":arguments}})),
        ],
        vec![event("response.output_text.delta", json!({"output_index":0,"delta":"done"}))],
    ]).await;
    let session = engine.run_with_terms(&model, &root, &cwd, "args", Value::Null, json!([TERM])).await;
    let db = open_db(&root);
    // Redirection creates the file before printf writes it. Wait for this
    // session's committed tool result before checking the original command.
    until(|| {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM journal WHERE session_id = ?1 AND type = 'tool.ended'
                AND json_extract(content, '$.call_id') = 'term-call')",
            [&session], |r| r.get::<_, bool>(0),
        ).unwrap().then_some(())
    }).await;
    assert_eq!(fs::read_to_string(cwd.join(format!("{TERM}.txt"))).unwrap(), "ok");
    let surfaces = collect(&engine, &session, &db).await;
    // The public tool proposal card masks the term in its arguments. The run-detail
    // read expands every card of the run (the history page collapses finished runs).
    let run_id = surfaces.timeline["items"].as_array().unwrap().iter()
        .find(|i| i["kind"] == "run").unwrap()["item_id"].as_str().unwrap().to_owned();
    let detail = engine.post("/sessions/timeline/read",
        json!({"session_id":session,"agent_id":"m","run_id":run_id})).await;
    let items = detail["items"].as_array().unwrap();
    let proposal = items.iter().find(|item| item["item_id"] == "tool:term-call")
        .unwrap_or_else(|| panic!("no proposal card; items: {detail}"));
    let displayed = proposal["arguments"]["command"].as_str()
        .unwrap_or_else(|| panic!("proposal shape: {proposal}"));
    assert!(!displayed.contains(TERM), "proposal carried the term: {displayed:?}");
    assert!(displayed.contains("[redacted]"), "proposal: {displayed:?}");
    // …while the journal's model message keeps the original arguments for replay.
    let calls = surfaces.journal_reply["tool_calls"].as_array().unwrap();
    assert_eq!(calls[0]["arguments"]["command"], command);
    engine.stop().await;
}

// @scenario model-output-redaction@beefd1e07543e210
#[tokio::test]
async fn omitted_terms_still_mask_sealed_values_in_model_output() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    const SECRET: &str = "sealed-no-list-value-123456";
    let exec = json!({"env": {"AW_SECRET": engine.seal(SECRET)}});
    // No term list declared (Null): the model answer repeats the sealed value.
    let model = Model::start_with_round_events(vec![
        vec![event("response.output_text.delta", json!({"output_index":0,
            "delta":format!("值是 {SECRET}")}))],
    ]).await;
    let session = engine.run_with_terms(&model, &root, &cwd, "no-list", exec, Value::Null).await;
    let db = open_db(&root);
    let surfaces = collect(&engine, &session, &db).await;
    let items = surfaces.timeline["items"].as_array().unwrap();
    let reply = items.iter().find(|item| item["kind"] == "assistant_message")
        .unwrap_or_else(|| panic!("no reply; items: {}", surfaces.timeline));
    assert_eq!(reply["text"], "值是 [redacted]");
    engine.stop().await;
}

// @scenario model-output-redaction@beefd1e07543e210
#[tokio::test]
async fn sealed_values_mask_model_output_but_a_plain_term_stays_in_tool_results() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    const SECRET: &str = "sealed-model-value-abcdef";
    let exec = json!({"env": {"AW_SECRET": engine.seal(SECRET)}});
    // Round 1: Bash prints both the sealed value and the plain term. The tool result masks
    // only the sealed value (CF-29); the plain term is ordinary tool text.
    // Round 2: the model repeats both in its answer — both are masked there (CF-30).
    let command = r#"printf 'secret=%s term=项目青竹\n' "$AW_SECRET""#;
    let model = Model::start_with_round_events(vec![
        vec![event("response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call","id":"fc-1","call_id":"echo-both","name":"Bash",
            "arguments":json!({"command":command}).to_string()}}))],
        vec![event("response.output_text.delta", json!({"output_index":0,
            "delta":format!("复述 {SECRET} 和 项目青竹")}))],
    ]).await;
    let session = engine.run_with_terms(&model, &root, &cwd, "union", exec, json!([TERM])).await;
    let db = open_db(&root);
    let row = until(|| {
        let rows = endings(&db);
        rows.into_iter().find(|row| row["call_id"] == "echo-both")
    }).await;
    // Tool result: sealed masked, plain term kept (the term list never reaches tool returns).
    assert_eq!(row["message"]["content"], "secret=[redacted] term=项目青竹\n");
    let surfaces = collect(&engine, &session, &db).await;
    let run_id = surfaces.timeline["items"].as_array().unwrap().iter()
        .find(|i| i["kind"] == "run").unwrap()["item_id"].as_str().unwrap().to_owned();
    let detail = engine.post("/sessions/timeline/read",
        json!({"session_id":session,"agent_id":"m","run_id":run_id})).await;
    let items = detail["items"].as_array().unwrap();
    let reply = items.iter().rev().find(|item| item["kind"] == "assistant_message")
        .unwrap_or_else(|| panic!("no reply; items: {detail}"));
    assert_eq!(reply["text"], "复述 [redacted] 和 [redacted]");
    engine.stop().await;
}

/// Scripted Responses SSE endpoint where each turn supplies its own full event list
/// (including `response.completed` or `response.failed` for model retry tests).
struct ScriptedModel {
    endpoint: String,
    serving: JoinHandle<()>,
}

impl ScriptedModel {
    async fn start(turns: Vec<Vec<String>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let turns = Arc::new(turns);
        let next_turn = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let serving = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let turns = turns.clone();
                let next_turn = next_turn.clone();
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let turns = turns.clone();
                    let next_turn = next_turn.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let _ = request.into_body().collect().await?.to_bytes();
                        let index = next_turn.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let mut stream = String::new();
                        if let Some(events) = turns.get(index) {
                            for frame in events {
                                stream.push_str(frame);
                            }
                        } else {
                            stream.push_str(&event(
                                "response.completed",
                                json!({"response":{"status":"completed"}}),
                            ));
                        }
                        Ok::<_, hyper::Error>(
                            Response::builder()
                                .header("content-type", "text/event-stream")
                                .body(Full::new(Bytes::from(stream)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            }
        });
        Self { endpoint, serving }
    }
}

impl Drop for ScriptedModel {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

/// Tracks every live SSE item by key across step switches and attempt retries, while
/// keeping every raw live fragment so assertions can reject even a transient plaintext leak.
#[derive(Default)]
struct LiveTracker {
    active: std::collections::HashMap<String, String>,
    retired: std::collections::HashMap<String, Vec<String>>,
    raw_fragments: Vec<(String, String)>,
    attempts: std::collections::HashMap<u64, Vec<u64>>,
}

impl LiveTracker {
    fn apply(&mut self, kind: &str, data: &Value) {
        match kind {
            "live_snapshot" => {
                if let Some(items) = data["items"].as_array() {
                    for item in items {
                        self.put_item(item);
                    }
                }
            }
            "live" => {
                let Some(op) = data.get("op").and_then(Value::as_object) else {
                    return;
                };
                if let Some(item) = op.get("put").and_then(|put| put.get("item")) {
                    self.put_item(item);
                } else if let Some(append) = op.get("append").and_then(Value::as_object) {
                    let key = append["key"].as_str().unwrap_or("");
                    let value = append["text"].as_str().unwrap_or("");
                    self.active.entry(key.to_owned()).or_default().push_str(value);
                    self.raw_fragments.push((key.to_owned(), value.to_owned()));
                }
            }
            "live_remove" => {
                if let Some(ids) = data["item_ids"].as_array() {
                    for id in ids.iter().filter_map(Value::as_str) {
                        if let Some(previous) = self.active.remove(id)
                            && !previous.is_empty()
                        {
                            self.retired.entry(id.to_owned()).or_default().push(previous);
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn put_item(&mut self, item: &Value) {
        let Some(key) = item["item_id"].as_str() else {
            return;
        };
        if key.ends_with(":attempt")
            && let (Some(step), Some(attempt)) = (item["step"].as_u64(), item["attempt"].as_u64())
        {
            self.attempts.entry(step).or_default().push(attempt);
        }
        if let Some(value) = item
            .get("text")
            .and_then(Value::as_str)
            .or_else(|| item.get("arguments").and_then(Value::as_str))
        {
            if let Some(previous) = self.active.insert(key.to_owned(), value.to_owned())
                && !previous.is_empty()
            {
                self.retired.entry(key.to_owned()).or_default().push(previous);
            }
            self.raw_fragments.push((key.to_owned(), value.to_owned()));
        }
    }

    fn values_for_suffix(&self, suffix: &str) -> Vec<String> {
        let mut out = Vec::new();
        for (key, values) in &self.retired {
            if key.ends_with(suffix) {
                out.extend(values.iter().cloned());
            }
        }
        for (key, value) in &self.active {
            if key.ends_with(suffix) && !value.is_empty() {
                out.push(value.clone());
            }
        }
        out
    }

    fn fragments_for_suffix(&self, suffix: &str) -> Vec<&str> {
        self.raw_fragments
            .iter()
            .filter(|(key, _)| key.ends_with(suffix))
            .map(|(_, value)| value.as_str())
            .collect()
    }

    fn has_text_for_suffix(&self, suffix: &str, needle: &str) -> bool {
        self.values_for_suffix(suffix)
            .iter()
            .any(|text| text.contains(needle))
    }
}

/// Subscribe and wait for the opening `live_snapshot` so the bus subscription is
/// guaranteed active before submitting any input or approval.
async fn open_ready_sse(engine: &Engine, session: &str) -> Sse {
    let mut sse = Sse::open(engine, session).await;
    timeout(DEADLINE, async {
        loop {
            let (kind, _) = sse.next().await;
            if kind == "live_snapshot" {
                return;
            }
        }
    })
    .await
    .expect("opening live_snapshot frame");
    sse
}

fn step_config(
    endpoint: &str,
    root: &Path,
    cwd: &Path,
    presence: &str,
    max_retries: u64,
    exec: Value,
    terms: Value,
    rules: Value,
) -> Value {
    let mut permission = json!({
        "presence": presence,
        "attitude": "proceed",
        "description": "Fixture sandbox",
        "paths": {"write": {"allow": ["{workspace}"]}, "read": {"deny": ["{workspace}/private-fixture"]}},
    });
    if !rules.is_null() {
        permission["rules"] = rules;
    }
    let mut config = json!({
        "agent": {"name": "m", "model_policy": {"model_id": "fixture-model"}, "tools": ["Bash"]},
        "models": [{"id": "fixture-model", "name": "fixture-model", "provider": "openai-responses",
            "base_url": endpoint, "max_retries": max_retries}],
        "devices": {"list": [if exec.is_null() {
            json!({"id": "host-ref", "type": "local", "root": root})
        } else {
            json!({"id": "host-ref", "type": "local", "root": root, "exec": exec})
        }]},
        "workspaces": {"active": "current", "list": [{"id": "current", "path": cwd, "device": "host-ref"}]},
        "permission": permission,
    });
    if !terms.is_null() {
        config["model_output_redaction"] = terms;
    }
    config
}

fn journal_rows(db: &Connection, session: &str) -> Vec<(String, Option<String>, Value)> {
    let mut stmt = db
        .prepare("SELECT type, run_id, content FROM journal WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq")
        .unwrap();
    stmt.query_map([session], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
        ))
    })
    .unwrap()
    .map(|row| {
        let (kind, run_id, raw) = row.unwrap();
        (kind, run_id, serde_json::from_str(&raw).unwrap())
    })
    .collect()
}

fn inbox_waiting(db: &Connection, session: &str, request_id: &str) -> bool {
    let queued: bool = db
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM inbox WHERE session_id = ?1 AND agent_id = 'm' AND request_id = ?2)",
            rusqlite::params![session, request_id],
            |row| row.get(0),
        )
        .unwrap();
    let received = journal_rows(db, session)
        .into_iter()
        .any(|(kind, _, body)| kind == "input.received" && body["request_id"] == request_id);
    queued && !received
}

// @proves CF-30 CF-03 CF-04
#[tokio::test]
async fn mid_run_config_change_updates_live_mask_on_next_step() {
    const STEP1_TERM: &str = "合成甲步词";
    const STEP2_TERM: &str = "合成乙步词";
    const STEP2_SECRET: &str = "synth-step2-sealed-7391";

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;

    let gate_cmd = "printf started > started; SECONDS=0; while [ ! -f release ] && [ \"$SECONDS\" -lt 25 ]; do /bin/sleep .05; done; test -f release || exit 15; printf done";
    let step2_cmd = format!("printf ok > {STEP2_TERM}.txt");
    let step2_args = json!({"command": step2_cmd}).to_string();
    let split = step2_args.find("乙").unwrap();
    let (args_head, args_tail) = step2_args.split_at(split);

    let model = ScriptedModel::start(vec![
        // Step 1 (old config: masks STEP1_TERM only; STEP2_TERM is ordinary text).
        vec![
            event("response.output_text.delta", json!({"output_index":0,"delta":"一步含合成甲"})),
            event("response.output_text.delta", json!({"output_index":0,"delta":"步词与合成乙步词"})),
            event("response.output_item.done", json!({"output_index":1,"item":{
                "type":"function_call","id":"fc-1","call_id":"gate-call","name":"Bash",
                "arguments":json!({"command":gate_cmd}).to_string()}})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
        // Step 2 (new config: masks STEP2_TERM + STEP2_SECRET; STEP1_TERM removed).
        vec![
            event("response.reasoning_summary_text.delta", json!({"output_index":0,"summary_index":0,"delta":"思考合成乙"})),
            event("response.reasoning_summary_text.delta", json!({"output_index":0,"summary_index":0,"delta":"步词中"})),
            event("response.output_text.delta", json!({"output_index":1,"delta":"二步含合成乙"})),
            event("response.output_text.delta", json!({"output_index":1,"delta":"步词与synth-step2-"})),
            event("response.output_text.delta", json!({"output_index":1,"delta":"sealed-7391与合成甲步词"})),
            event("response.output_item.added", json!({"output_index":2,"item":{
                "type":"function_call","id":"fc-2","call_id":"step2-call","name":"Bash","arguments":""}})),
            event("response.function_call_arguments.delta", json!({"output_index":2,"item_id":"fc-2","delta":args_head})),
            event("response.function_call_arguments.delta", json!({"output_index":2,"item_id":"fc-2","delta":args_tail})),
            event("response.output_item.done", json!({"output_index":2,"item":{
                "type":"function_call","id":"fc-2","call_id":"step2-call","name":"Bash","arguments":step2_args}})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
        // Step 3: short close.
        vec![
            event("response.output_text.delta", json!({"output_index":0,"delta":"收尾完成"})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
    ])
    .await;

    let session = engine
        .post("/sessions/create", json!({"main_agent_id":"m","request_id":"mid-run-session"}))
        .await["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut sse = open_ready_sse(&engine, &session).await;
    let mut tracker = LiveTracker::default();

    let receipt = engine
        .post("/sessions/inputs/submit", json!({
            "session_id": session,
            "request_id": "mid-run-msg-1",
            "input": {"kind": "message", "text": "Start step one."},
            "config": step_config(&model.endpoint, &root, &cwd, "unattended", 0, Value::Null, json!([STEP1_TERM]), Value::Null),
        }))
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"mid-run-msg-1"}));

    // Before config change: step 1 live text masks STEP1_TERM and leaves STEP2_TERM untouched.
    timeout(DEADLINE, async {
        loop {
            let (kind, data) = sse.next().await;
            tracker.apply(&kind, &data);
            if tracker.has_text_for_suffix(":1:text", "与合成乙步词") {
                return;
            }
        }
    })
    .await
    .expect("step 1 live text");
    assert!(
        tracker.fragments_for_suffix(":1:text").iter().all(|f| !f.contains(STEP1_TERM)),
        "step 1 live stream leaked STEP1_TERM: {:?}",
        tracker.fragments_for_suffix(":1:text")
    );
    assert_eq!(
        tracker.values_for_suffix(":1:text"),
        vec!["一步含[redacted]与合成乙步词".to_owned()]
    );

    let db = open_db(&root);
    until(|| {
        (cwd.join("started").exists()
            && journal_rows(&db, &session)
                .iter()
                .any(|(kind, _, body)| kind == "tool.dispatched" && body["call_id"] == "gate-call"))
        .then_some(())
    })
    .await;

    // Submit a mid-run message updating model_output_redaction and adding a sealed secret.
    let step2_exec = json!({"env": {"AW_STEP2_SECRET": engine.seal(STEP2_SECRET)}});
    let receipt2 = engine
        .post("/sessions/inputs/submit", json!({
            "session_id": session,
            "request_id": "mid-run-msg-2",
            "input": {"kind": "message", "text": "Switch redaction terms for step two."},
            "config": step_config(&model.endpoint, &root, &cwd, "unattended", 0, step2_exec, json!([STEP2_TERM]), Value::Null),
        }))
        .await;
    assert_eq!(receipt2, json!({"status":"accepted","request_id":"mid-run-msg-2"}));
    until(|| inbox_waiting(&db, &session, "mid-run-msg-2").then_some(())).await;
    fs::write(cwd.join("release"), "go").unwrap();

    // Observe step 2 live thinking, text, and tool-call preview until step 3 closes.
    timeout(DEADLINE, async {
        loop {
            let (kind, data) = sse.next().await;
            tracker.apply(&kind, &data);
            if tracker.has_text_for_suffix(":3:text", "收尾完成") {
                return;
            }
        }
    })
    .await
    .expect("step 2 and step 3 live frames");
    drop(sse);

    for suffix in [":2:thinking", ":2:text", "live:tool_call:step2-call"] {
        let fragments = tracker.fragments_for_suffix(suffix);
        assert!(!fragments.is_empty(), "expected live frames for {suffix}");
        assert!(
            fragments.iter().all(|f| !f.contains(STEP2_TERM) && !f.contains(STEP2_SECRET)),
            "step 2 live stream ({suffix}) leaked new config terms/secrets: {fragments:?}"
        );
    }
    assert_eq!(
        tracker.values_for_suffix(":2:thinking"),
        vec!["思考[redacted]中".to_owned()]
    );
    assert_eq!(
        tracker.values_for_suffix(":2:text"),
        vec!["二步含[redacted]与[redacted]与合成甲步词".to_owned()]
    );
    let tool_previews = tracker.values_for_suffix("live:tool_call:step2-call");
    assert!(
        tool_previews.iter().any(|args| args.contains("[redacted]") && !args.contains(STEP2_TERM)),
        "step 2 live tool preview: {tool_previews:?}"
    );

    // Faithful execution: step 2 command kept the original filename on device.
    until(|| cwd.join(format!("{STEP2_TERM}.txt")).exists().then_some(())).await;
    assert_eq!(fs::read_to_string(cwd.join(format!("{STEP2_TERM}.txt"))).unwrap(), "ok");

    // Durable journal: single Run across all 3 steps; msg-2 read between step 1 and step 2.
    until(|| {
        journal_rows(&db, &session)
            .iter()
            .any(|(kind, _, _)| kind == "run.ended")
            .then_some(())
    })
    .await;
    let rows = journal_rows(&db, &session);
    let started_runs: Vec<_> = rows.iter().filter(|(k, _, _)| k == "run.started").collect();
    assert_eq!(started_runs.len(), 1, "all steps must stay in one Run");
    let step1_end = rows.iter().position(|(k, _, _)| k == "step.ended").unwrap();
    let msg2_in = rows
        .iter()
        .position(|(k, _, body)| k == "input.received" && body["request_id"] == "mid-run-msg-2")
        .unwrap();
    let model_rows: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, (k, _, _))| k == "model.call")
        .collect();
    assert_eq!(model_rows.len(), 3, "expected 3 model.call rows");
    let step1_model = model_rows[0].0;
    let step2_model = model_rows[1].0;
    let step3_model = model_rows[2].0;
    assert!(step1_end < msg2_in && msg2_in < step2_model, "ordering: {step1_end} < {msg2_in} < {step2_model}");

    // The only durable model facts are the model's originals, including calls.
    assert!(rows.iter().all(|(_, _, row)| row.get("public_output").is_none()));
    let first = &rows[step1_model].2["message"];
    let second = &rows[step2_model].2["message"];
    assert_eq!(first["content"], format!("一步含{STEP1_TERM}与{STEP2_TERM}"));
    assert_eq!(second["reasoning"], format!("思考{STEP2_TERM}中"));
    assert_eq!(second["tool_calls"][0]["arguments"]["command"], step2_cmd);
    assert_eq!(rows[step3_model].2["message"]["content"], "收尾完成");

    // These are diagnostic/model-input reads, not the ordinary timeline. Check
    // the same two steps through both APIs, including the real tool argument.
    for route in ["/v1/sessions/context", "/v1/sessions/context-entries"] {
        let context = engine.post(route, json!({"session_id":session,"agent_id":"m"})).await;
        let entries = context["entries"].as_array().unwrap();
        for original in [first, second] {
            let entry = entries.iter().find(|entry| entry["role"] == "assistant"
                && entry["content"] == original["content"]).expect("original assistant message");
            assert_eq!(entry["tool_calls"][0]["arguments"], original["tool_calls"][0]["arguments"]);
        }
    }
    let run_id = started_runs[0].1.as_deref().unwrap();
    let detail = engine
        .post("/sessions/timeline/read", json!({"session_id":session,"agent_id":"m","run_id":run_id}))
        .await;
    let items = detail["items"].as_array().unwrap();
    // Step 1's historical card must NOT re-expose STEP1_TERM after step 2 removed it.
    let step1_card = items
        .iter()
        .find(|i| i["kind"] == "assistant_message" && i["text"].as_str().is_some_and(|t| t.starts_with("一步含")))
        .unwrap_or_else(|| panic!("missing step 1 assistant card: {detail}"));
    assert_eq!(step1_card["text"], "一步含[redacted]与合成乙步词");
    assert!(
        items.iter().any(|i| i["kind"] == "assistant_message"
            && i["text"] == "二步含[redacted]与[redacted]与合成甲步词"),
        "timeline detail: {detail}"
    );
    assert_eq!(
        rows[step2_model].2["message"]["content"],
        format!("二步含{STEP2_TERM}与{STEP2_SECRET}与{STEP1_TERM}")
    );

    // Rebuild the persisted views from the raw journal with a changed term list.
    // Compare display fields, not rev/cursors: restore deliberately changes those.
    let card_values = |page: &Value| -> Vec<Value> {
        page["items"].as_array().unwrap().iter()
            .filter(|item| matches!(item["kind"].as_str(), Some("assistant_message" | "thinking"))
                || item["item_id"] == "tool:step2-call")
            .map(|item| json!([item["item_id"], item["kind"], item["text"], item["arguments"]]))
            .collect()
    };
    let before_rebuild = card_values(&detail);
    for (action, outcome) in [("archive", "archived"), ("restore", "restored")] {
        let result = engine.post(&format!("/sessions/{action}"),
            json!({"session_id":session,"request_id":format!("mask-{action}")})).await;
        assert_eq!(result["status"], outcome);
    }
    let rebuilt = engine.post("/sessions/timeline/read",
        json!({"session_id":session,"agent_id":"m","run_id":run_id})).await;
    assert_eq!(card_values(&rebuilt), before_rebuild);
    engine.stop().await;
}

// @proves CF-30 CF-03
#[tokio::test]
async fn mid_run_config_change_retains_new_live_mask_across_model_retry() {
    const OLD_TERM: &str = "合成重试旧词";
    const NEW_TERM: &str = "合成重试新词";

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;

    let gate_cmd = "printf started > started; SECONDS=0; while [ ! -f release ] && [ \"$SECONDS\" -lt 25 ]; do /bin/sleep .05; done; test -f release || exit 15; printf done";
    let model = ScriptedModel::start(vec![
        // Step 1: hold open in the same Run while config changes.
        vec![
            event("response.output_item.done", json!({"output_index":0,"item":{
                "type":"function_call","id":"fc-1","call_id":"retry-gate","name":"Bash",
                "arguments":json!({"command":gate_cmd}).to_string()}})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
        // Step 2, Attempt 1: streams NEW_TERM across deltas then fails retryably.
        vec![
            event("response.output_text.delta", json!({"output_index":0,"delta":"一试合成重"})),
            event("response.output_text.delta", json!({"output_index":0,"delta":"试新词中断"})),
            event("response.failed", json!({"response":{"status":"failed","error":{
                "code":"server_error","message":"synthetic retryable failure"}}})),
        ],
        // Step 2, Attempt 2: retries under the same new config and succeeds.
        vec![
            event("response.output_text.delta", json!({"output_index":0,"delta":"二试合成重"})),
            event("response.output_text.delta", json!({"output_index":0,"delta":"试新词与合成重试旧词完成"})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
    ])
    .await;

    let session = engine
        .post("/sessions/create", json!({"main_agent_id":"m","request_id":"retry-mask-session"}))
        .await["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut sse = open_ready_sse(&engine, &session).await;
    let mut tracker = LiveTracker::default();

    let receipt = engine
        .post("/sessions/inputs/submit", json!({
            "session_id": session,
            "request_id": "retry-mask-msg-1",
            "input": {"kind": "message", "text": "Start step one."},
            "config": step_config(&model.endpoint, &root, &cwd, "unattended", 1, Value::Null, json!([OLD_TERM]), Value::Null),
        }))
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"retry-mask-msg-1"}));

    let db = open_db(&root);
    until(|| {
        (cwd.join("started").exists()
            && journal_rows(&db, &session)
                .iter()
                .any(|(kind, _, body)| kind == "tool.dispatched" && body["call_id"] == "retry-gate"))
        .then_some(())
    })
    .await;

    let receipt2 = engine
        .post("/sessions/inputs/submit", json!({
            "session_id": session,
            "request_id": "retry-mask-msg-2",
            "input": {"kind": "message", "text": "Update redaction before step two retries."},
            "config": step_config(&model.endpoint, &root, &cwd, "unattended", 1, Value::Null, json!([NEW_TERM]), Value::Null),
        }))
        .await;
    assert_eq!(receipt2, json!({"status":"accepted","request_id":"retry-mask-msg-2"}));
    until(|| inbox_waiting(&db, &session, "retry-mask-msg-2").then_some(())).await;
    fs::write(cwd.join("release"), "go").unwrap();

    timeout(DEADLINE, async {
        loop {
            let (kind, data) = sse.next().await;
            tracker.apply(&kind, &data);
            if tracker.has_text_for_suffix(":2:text", "完成") {
                return;
            }
        }
    })
    .await
    .expect("step 2 retry live frames");
    drop(sse);

    assert_eq!(
        tracker.attempts.get(&2).map(Vec::as_slice),
        Some(&[1, 2][..]),
        "expected both step 2 attempts live: {:?}",
        tracker.attempts
    );
    let step2_fragments = tracker.fragments_for_suffix(":2:text");
    assert!(
        step2_fragments.iter().all(|f| !f.contains(NEW_TERM)),
        "step 2 attempt 1 or 2 leaked NEW_TERM: {step2_fragments:?}"
    );
    let step2_texts = tracker.values_for_suffix(":2:text");
    assert_eq!(
        step2_texts,
        vec![
            "一试[redacted]中断".to_owned(),
            "二试[redacted]与合成重试旧词完成".to_owned(),
        ]
    );

    until(|| {
        journal_rows(&db, &session)
            .iter()
            .any(|(kind, _, _)| kind == "run.ended")
            .then_some(())
    })
    .await;
    let rows = journal_rows(&db, &session);
    let started_runs: Vec<_> = rows.iter().filter(|(k, _, _)| k == "run.started").collect();
    assert_eq!(started_runs.len(), 1, "retry must stay in the same Run");
    let step2_call = rows
        .iter()
        .filter(|(k, _, _)| k == "model.call")
        .nth(1)
        .expect("step 2 model.call row");
    assert_eq!(
        step2_call.2["retries"].as_array().map(Vec::len),
        Some(1),
        "expected one recorded retry on step 2 model.call: {}",
        step2_call.2
    );
    assert_eq!(
        step2_call.2["message"]["content"],
        format!("二试{NEW_TERM}与{OLD_TERM}完成")
    );
    assert!(step2_call.2.get("public_output").is_none());
    let run_id = started_runs[0].1.as_deref().unwrap();
    let detail = engine
        .post("/sessions/timeline/read", json!({"session_id":session,"agent_id":"m","run_id":run_id}))
        .await;
    assert!(
        detail["items"].as_array().unwrap().iter().any(|i| {
            i["kind"] == "assistant_message" && i["text"] == "二试[redacted]与合成重试旧词完成"
        }),
        "timeline detail: {detail}"
    );
    engine.stop().await;
}

// @proves CF-30 CF-03 CF-04
#[tokio::test]
async fn resumed_run_after_restart_updates_live_mask_for_next_step() {
    const BEFORE_TERM: &str = "合成恢复旧词";
    const AFTER_TERM: &str = "合成恢复新词";

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let rules = json!([{
        "tools": "Bash",
        "agents": "*",
        "match": {"command_contains": "ask-marker"},
        "decision": "ask",
        "reason": "Fixture approval"
    }]);

    let model = ScriptedModel::start(vec![
        // Step 1: suspended waiting for approval under BEFORE_TERM.
        vec![
            event("response.output_item.done", json!({"output_index":0,"item":{
                "type":"function_call","id":"fc-1","call_id":"resume-ask","name":"Bash",
                "arguments":json!({"command":"printf ok > ask-marker-resume.txt"}).to_string()}})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
        // Step 2 after restart + resume + config switch: streams AFTER_TERM across deltas.
        vec![
            event("response.output_text.delta", json!({"output_index":0,"delta":"恢复后续合成恢"})),
            event("response.output_text.delta", json!({"output_index":0,"delta":"复新词与合成恢复旧词结束"})),
            event("response.completed", json!({"response":{"status":"completed"}})),
        ],
    ])
    .await;

    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    let token = engine.token.clone();
    let session = engine
        .post("/sessions/create", json!({"main_agent_id":"m","request_id":"resume-mask-session"}))
        .await["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let receipt = engine
        .post("/sessions/inputs/submit", json!({
            "session_id": session,
            "request_id": "resume-mask-msg-1",
            "input": {"kind": "message", "text": "Run gated step one."},
            "config": step_config(&model.endpoint, &root, &cwd, "attended", 0, Value::Null, json!([BEFORE_TERM]), rules.clone()),
        }))
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"resume-mask-msg-1"}));

    let db = open_db(&root);
    let block_id = until(|| {
        let rows = journal_rows(&db, &session);
        let released: bool = db
            .query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = 'm')",
                [&session],
                |row| row.get(0),
            )
            .unwrap();
        let approval = rows
            .iter()
            .find(|(k, _, _)| k == "approval.started")
            .and_then(|(_, _, body)| body["block_id"].as_str().map(str::to_owned));
        if released { approval } else { None }
    })
    .await;
    // Restart the Engine while the Run is suspended on step 1 (still holding BEFORE_TERM).
    engine.stop().await;

    let engine = Engine::start_with_master(&root, shell_engine_ops(), Some(token), Some(master())).await;
    let mut sse = open_ready_sse(&engine, &session).await;
    let mut tracker = LiveTracker::default();

    // Queue a new config for step 2, then approve step 1 so the resumed Run advances into step 2.
    let receipt2 = engine
        .post("/sessions/inputs/submit", json!({
            "session_id": session,
            "request_id": "resume-mask-msg-2",
            "input": {"kind": "message", "text": "Switch redaction terms after resume."},
            "config": step_config(&model.endpoint, &root, &cwd, "attended", 0, Value::Null, json!([AFTER_TERM]), rules),
        }))
        .await;
    assert_eq!(receipt2, json!({"status":"accepted","request_id":"resume-mask-msg-2"}));
    until(|| inbox_waiting(&db, &session, "resume-mask-msg-2").then_some(())).await;

    let approved = engine
        .post("/sessions/blocks/respond", json!({
            "session_id": session,
            "block_id": block_id,
            "response": {"kind": "approval", "decision": "approved"},
        }))
        .await;
    assert_eq!(approved, json!({"status": "recorded", "block_id": block_id}));

    timeout(DEADLINE, async {
        loop {
            let (kind, data) = sse.next().await;
            tracker.apply(&kind, &data);
            if tracker.has_text_for_suffix(":2:text", "结束") {
                return;
            }
        }
    })
    .await
    .expect("step 2 live text after restart + resume");
    drop(sse);

    let step2_fragments = tracker.fragments_for_suffix(":2:text");
    assert!(!step2_fragments.is_empty(), "expected step 2 live frames");
    assert!(
        step2_fragments.iter().all(|f| !f.contains(AFTER_TERM)),
        "step 2 live stream after resume leaked AFTER_TERM: {step2_fragments:?}"
    );
    assert_eq!(
        tracker.values_for_suffix(":2:text"),
        vec!["恢复后续[redacted]与合成恢复旧词结束".to_owned()]
    );

    until(|| {
        journal_rows(&db, &session)
            .iter()
            .any(|(kind, _, _)| kind == "run.ended")
            .then_some(())
    })
    .await;
    assert_eq!(fs::read_to_string(cwd.join("ask-marker-resume.txt")).unwrap(), "ok");
    let rows = journal_rows(&db, &session);
    let started_runs: Vec<_> = rows.iter().filter(|(k, _, _)| k == "run.started").collect();
    assert_eq!(started_runs.len(), 1, "restart + approval must resume the same Run");
    let step2_call = rows
        .iter()
        .filter(|(k, _, _)| k == "model.call")
        .nth(1)
        .expect("step 2 model.call after resume");
    assert!(step2_call.2.get("public_output").is_none());
    assert_eq!(step2_call.2["message"]["content"], format!("恢复后续{AFTER_TERM}与{BEFORE_TERM}结束"));
    let run_id = started_runs[0].1.as_deref().unwrap();
    let detail = engine
        .post("/sessions/timeline/read", json!({"session_id":session,"agent_id":"m","run_id":run_id}))
        .await;
    assert!(
        detail["items"].as_array().unwrap().iter().any(|i| {
            i["kind"] == "assistant_message" && i["text"] == "恢复后续[redacted]与合成恢复旧词结束"
        }),
        "timeline detail: {detail}"
    );
    engine.stop().await;
}

// @proves CF-30 V-13
// @scenario timeline-card-keeps-long-text@9e026d36225a1bf5
#[tokio::test]
async fn a_long_argument_reaches_the_public_card_whole_with_the_term_replaced() {
    const TERM: &str = "合成截断词";
    // The term sits far past the former 4096-byte preview clip, which used to cut the
    // command off before it: the card now carries the whole command, mask included.
    const PREFIX: usize = 6000 - "printf ".len();
    let command = format!("printf {}{TERM}tail >/dev/null", "y".repeat(PREFIX));
    assert_eq!(command.find(TERM), Some(6000));

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    let arguments = json!({"command": command}).to_string();
    let model = Model::start_with_round_events(vec![
        vec![event("response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call","id":"fc-1","call_id":"trunc-call","name":"Bash",
            "arguments":arguments}}))],
        vec![event("response.output_text.delta", json!({"output_index":0,"delta":"done"}))],
    ]).await;
    let session = engine.run_with_terms(&model, &root, &cwd, "trunc", Value::Null, json!([TERM])).await;
    let db = open_db(&root);
    let surfaces = collect(&engine, &session, &db).await;

    // The durable journal keeps the real arguments for native replay and execution.
    let calls = surfaces.journal_reply["tool_calls"].as_array().unwrap();
    assert_eq!(calls[0]["arguments"]["command"], command);
    assert!(calls[0]["arguments"]["command"].as_str().unwrap().contains(TERM));
    // The public proposal card is published whole after masking: no fragment of the term, no clip.
    let run_id = surfaces.timeline["items"].as_array().unwrap().iter()
        .find(|i| i["kind"] == "run").unwrap()["item_id"].as_str().unwrap().to_owned();
    let detail = engine.post("/sessions/timeline/read",
        json!({"session_id":session,"agent_id":"m","run_id":run_id})).await;
    let proposal = detail["items"].as_array().unwrap().iter()
        .find(|item| item["item_id"] == "tool:trunc-call")
        .unwrap_or_else(|| panic!("no proposal card; items: {detail}"));
    let card = proposal.to_string();
    assert!(!card.contains(TERM), "card carried the term");
    assert!(!card.contains("合成截"), "card carried a fragment of the term");
    let shown = proposal["arguments"]["command"].as_str().unwrap_or_else(|| panic!("card has no command: {card}"));
    assert_eq!(shown, command.replacen(TERM, "[redacted]", 1), "the whole command reaches the card, mask included");
    assert!(!shown.ends_with('…'), "the card is not clipped");
    engine.stop().await;
}
