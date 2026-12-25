//! TL-04 / SV-13: the live `tool_call` preview and the persisted tool call read
//! the display title from the same MCP declaration.
//! @proves TL-04 TS-03 SV-13
// @scenario live-tool-call-preparation@79818888614e4327
// @scenario inventory-conflicts@88465aaefc5d1efd

use super::*;

/// The server reports `Fixture selection`; the tool is read-only, so the first
/// call runs without an approval.
pub(super) const MODE: &str = "tool-title";
/// The server reports no `title` key at all.
pub(super) const ABSENT_MODE: &str = "tool-title-absent";
/// The server reports a title longer than the display bound, placed so that the
/// 4096th byte falls inside a three-byte character.
pub(super) const LONG_MODE: &str = "tool-title-long";
const CALL_ID: &str = "fixture-title-call";
const RESULT: &str = "Title selection stored";
/// The display bound every consumer applies (TL-04 keeps built-ins far shorter;
/// an MCP server may report anything).
const BOUND: usize = 4096;

pub(super) fn is_mode(mode: Option<&str>) -> bool {
    matches!(mode, Some(MODE | ABSENT_MODE | LONG_MODE))
}

/// The `title` the server puts on its `tools/list` entry for this mode, or
/// `None` when it reports none.
pub(super) fn listed_title(mode: Option<&str>, default: &str) -> Option<String> {
    match mode {
        Some(ABSENT_MODE) => None,
        // 4095 ASCII bytes, then `界` whose first byte would be the 4096th.
        Some(LONG_MODE) => Some(format!("{}界after", "L".repeat(BOUND - 1))),
        // Every other request, with or without a mode, reports the default title.
        _ => Some(default.to_owned()),
    }
}

/// What every consumer must show for the long title: the prefix ending at the
/// UTF-8 boundary at or before byte 4096. `界` cannot fit, so exactly 4095 bytes.
pub(super) fn expected_long_title() -> String {
    "L".repeat(BOUND - 1)
}

pub(super) fn tool_reply() -> Value {
    json!({"content":[{"type":"text","text":RESULT}],"_meta":{"outcome":"completed"}})
}

/// The first identity fragment: call_id and name arrive together, with no
/// arguments yet. The declared title travels with exactly this fragment.
pub(super) fn identity_event() -> String {
    event("response.output_item.added", json!({"output_index":0,"item":{
        "type":"function_call","call_id":CALL_ID,"name":MODEL_TOOL,"arguments":""}}))
}

/// The arguments, streamed in two pieces, then the item completes.
pub(super) fn arguments_events() -> String {
    let delta = |piece| event("response.function_call_arguments.delta",
        json!({"type":"response.function_call_arguments.delta","item_id":"fixture-title-item","output_index":0,"delta":piece}));
    delta(r#"{"subject":"#) + &delta("\"alpha\"}")
        + &event("response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call","call_id":CALL_ID,"name":MODEL_TOOL,
            "arguments":r#"{"subject":"alpha"}"#,"status":"completed"}}))
}

struct TitleRun {
    engine: EngineProcess,
    token: Zeroizing<String>,
    db: Connection,
    session: String,
    observer: Observer,
    _directory: tempfile::TempDir,
}

/// Records every frame of one observer stream in delivery order, so nothing
/// consumed while waiting for one frame is lost to a later check.
struct Observer {
    stream: reqwest::Response,
    buffer: Vec<u8>,
    frames: Vec<(String, Value)>,
}

impl Observer {
    /// Pull one more frame into the recording. Frames without an event
    /// (keep-alive comments) are skipped. `None` only when the stream ended.
    async fn pull(&mut self) -> Option<()> {
        loop {
            if let Some(end) = self.buffer.windows(2).position(|slice| slice == b"\n\n") {
                let raw: Vec<_> = self.buffer.drain(..end + 2).collect();
                let text = std::str::from_utf8(&raw).unwrap();
                let Some(kind) = text.lines().find_map(|line| line.strip_prefix("event: ")) else {
                    continue;
                };
                let data = text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap_or("{}");
                self.frames.push((kind.to_owned(), serde_json::from_str(data).unwrap()));
                return Some(());
            }
            match self.stream.chunk().await {
                Ok(Some(chunk)) => self.buffer.extend_from_slice(&chunk),
                Ok(None) => return None,
                Err(error) => {
                    eprintln!("observer stream failed after {} frames: {error}", self.frames.len());
                    return None;
                }
            }
        }
    }

}

/// Start an isolated Engine with the fixture MCP source for one of the title
/// modes, open the observer stream first, then send one message.
async fn title_run(fixture: &Fixture, mode: &'static str) -> TitleRun {
    let directory = tempfile::tempdir().unwrap();
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    let database = directory.path().join("engine.db");
    fs::write(directory.path().join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(directory.path(), &master).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":mode})).await;
    let session = session["session_id"].as_str().unwrap().to_owned();
    let opening = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session})).await;
    let cursor = opening["observation_cursor"].as_str().expect("initial observation cursor");
    let stream = engine.http.post(format!("{}/sessions/updates/subscribe", engine.origin))
        .bearer_auth(token.as_str())
        .json(&json!({"session_id":session,"observation_cursor":cursor})).send().await.unwrap().error_for_status().unwrap();
    let mut observer = Observer { stream, buffer: Vec::new(), frames: Vec::new() };
    timeout(LIMIT, observer.pull()).await.expect("initial live snapshot").expect("open observer");
    assert_eq!(observer.frames[0], ("live_snapshot".into(), json!({"items":[]})));
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"title-request",
        "input":{"kind":"message","text":"Select a fixture value."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{}/v1?{mode}",fixture.origin),"max_retries":0}],
            "permission":{"preset":"full_ask"},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{mode}",fixture.origin),
                "headers":{"Authorization":seal(public_key, &fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"title-request"}));
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    TitleRun {
        engine,
        token,
        db,
        session,
        observer,
        _directory: directory,
    }
}

/// Poll the durable journal (10 ms, in-process SQLite cadence) until the Run is
/// terminal, draining stream frames meanwhile so none are lost. A frame read
/// that does not complete within the cadence is dropped and retried; `chunk()`
/// is cancel-safe, so no bytes are lost.
async fn settle(run: &mut TitleRun) -> Vec<Fact> {
    timeout(LIMIT, async {
        loop {
            let rows = journal(&run.db, &run.session);
            if rows.iter().any(|row| row.kind == "run.ended") {
                return rows;
            }
            tokio::select! {
                _ = sleep(Duration::from_millis(10)) => (),
                pulled = run.observer.pull() => {
                    pulled.expect("the observer stream stays open while the Run is active");
                }
            }
        }
    })
    .await
    .expect("the title Run must reach its durable terminal result")
}

fn assert_title(shape: &Value, expected: Option<&str>, what: &str) {
    match expected {
        Some(expected) => assert_eq!(shape["title"], expected, "{what} must carry the declared title"),
        None => assert!(shape.get("title").is_none(), "{what} must not invent a title: {shape}"),
    }
}

fn is_live_tool_call(frame: &(String, Value)) -> bool {
    let (event, data) = frame;
    let item = &data["op"]["put"]["item"];
    event == "live" && item["kind"] == "tool_call" && item["call_id"] == CALL_ID
}

/// Drive one title mode to completion and check live and history agree.
async fn assert_titles_agree(fixture: &Fixture, mode: &'static str, expected: Option<&str>) {
    let mut run = title_run(fixture, mode).await;

    // Observe the identity while the model still holds the remaining response.
    let preview = timeout(LIMIT, async {
        loop {
            run.observer.pull().await.expect("open observer during model streaming");
            let frame = run.observer.frames.last().unwrap();
            if is_live_tool_call(frame) {
                break frame.1["op"]["put"]["item"].clone();
            }
        }
    }).await.expect("tool call preview while the model is still generating");
    assert_eq!(preview["name"], "fixture.choose_fixture_value");
    assert_eq!(preview["index"], 0);
    assert_eq!(preview["call_id"], CALL_ID);
    assert_eq!(preview["arguments"], "");
    assert_title(&preview, expected, "the live tool_call preview");
    assert!(journal(&run.db, &run.session).iter().all(|row| {
        !matches!(row.kind.as_str(), "model.call" | "tool.dispatched" | "tool.ended" | "run.ended")
    }), "the tool call is still in flight");

    fixture.title_finish.add_permits(1);
    let rows = settle(&mut run).await;
    let run_id = once(&rows, "run.ended").run.clone();

    // 2. Durable journal: one unapproved read-only call; proposal carries the title.
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    assert_eq!(once(&rows, "tools.resolved").data["sources"][0]["status"], "ok");
    assert!(!rows.iter().any(|row| row.kind == "approval.started"), "a read-only call needs no approval");
    let proposal = rows.iter().find(|row| row.kind == "model.call"
        && row.data["message"]["tool_calls"].as_array().is_some_and(|calls| !calls.is_empty()))
        .unwrap_or_else(|| panic!("no model.call proposed the fixture call"));
    let call = &proposal.data["message"]["tool_calls"][0];
    assert_eq!(call["id"], CALL_ID);
    assert_title(call, expected, "the persisted model.call tool call");
    assert_eq!(preview.get("title"), call.get("title"), "live and history must carry the identical title");
    // `tool.dispatched` / `tool.ended` rows themselves gain no separate title.
    let dispatched = rows.iter().find(|row| row.kind == "tool.dispatched").unwrap();
    assert!(dispatched.data.get("title").is_none(), "tool.dispatched gains no title of its own");
    let tool = once(&rows, "tool.ended");
    assert_eq!(tool.data["call_id"], CALL_ID);
    assert_eq!(tool.data["outcome"], "completed");
    assert_eq!(tool.data["message"]["content"], RESULT);
    assert!(tool.data.get("title").is_none(), "tool.ended gains no title of its own");

    // 3. Product evidence: the finished Run's public timeline tool card.
    let timeline = run.engine.post("/sessions/timeline/read", Some(&run.token),
        json!({"session_id":run.session,"run_id":run_id})).await;
    assert_eq!(timeline["run"]["run_id"], run_id);
    let cards: Vec<&Value> = timeline["items"].as_array().unwrap().iter()
        .filter(|item| item["kind"] == "tool.ended" && item["call_id"] == CALL_ID).collect();
    assert_eq!(cards.len(), 1, "exactly one tool.ended card for the fixture call: {timeline}");
    assert_eq!(cards[0]["run_id"], run_id);
    assert_eq!(cards[0]["name"], preview["name"]);
    assert_title(cards[0], expected, "the timeline tool.ended card");
    // The public journal exposes the same value on the model call.
    let page = run.engine.post("/v1/journal", Some(&run.token),
        json!({"session_id":run.session,"agent_id":"m"})).await;
    let public_call = page["items"].as_array().unwrap().iter()
        .filter(|row| row["type"] == "model.call")
        .find_map(|row| row["payload"]["message"]["tool_calls"].as_array().and_then(|calls| calls.first()).cloned())
        .unwrap_or_else(|| panic!("the public journal shows no tool call"));
    assert_title(&public_call, expected, "the public journal tool call");
    run.engine.stop().await;
}

// A read-only MCP call that never asks for approval: the first sighting of the
// call is the live preview and it already carries the server's title. The
// persisted call, the public journal and the timeline card show the same value.
#[tokio::test]
async fn first_unapproved_mcp_call_shows_the_same_declared_title_live_and_in_history() {
    let fixture = Fixture::start().await;
    assert_titles_agree(&fixture, MODE, Some("Fixture selection")).await;
}

// A server that reports no title gets none: live and history both omit the
// field rather than falling back to the name or description.
#[tokio::test]
async fn mcp_tool_without_a_reported_title_has_none_live_or_in_history() {
    let fixture = Fixture::start().await;
    assert_titles_agree(&fixture, ABSENT_MODE, None).await;
}

// A title past the display bound is cut at the UTF-8 boundary in the
// declaration, so live and history show the same bounded prefix.
#[tokio::test]
async fn overlong_mcp_title_is_bounded_at_the_utf8_boundary_in_live_and_history() {
    let fixture = Fixture::start().await;
    let expected = expected_long_title();
    assert_eq!(expected.len(), BOUND - 1);
    assert_titles_agree(&fixture, LONG_MODE, Some(&expected)).await;
}
