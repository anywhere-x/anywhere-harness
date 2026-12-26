//! TL-19 public behaviour of an ordinary tool result that is larger than the
//! configured preview limit. The source is a plain text result of a
//! Streamable HTTP MCP tool on the existing loopback business fixture: the
//! Runtime must bound the text the model receives, keep the tool's own
//! outcome, and say plainly when the full text could not be kept.
//!
//! The tests cover the exact-limit case, text publication with and without a
//! Device data root, external wait answers after restart, and Local Device Read
//! budgeting. The full scenarios also cover remote paging and retries.

use super::*;

/// Query mode that selects this module's script in the shared fixture.
pub(super) const MODE: &str = "result-offload";

const OVER: &str = "offload-over-limit";
const UNSAVED: &str = "offload-unsaved";
const EXACT: &str = "offload-exact-limit";

/// Tokens of the single-result limit, fixed by the product for this step.
/// Four characters per token, as the limit calculation defines it.
const LIMIT_TOKENS: u64 = 250;
const LIMIT_CHARS: usize = (LIMIT_TOKENS * 4) as usize;

// Plain ASCII words only: no JSON escaping, no XML escaping and no redaction
// marker, so one produced character is exactly one delivered character.
const WORDS: &str = "alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima";
const FULL_TEXT_TAIL: &str = "report footer: final measurement recorded";

/// A plain, ordinary long text with exactly `tokens * 4` ASCII characters.
fn plain_text(tokens: u64) -> String {
    let size = (tokens * 4) as usize;
    let mut text = format!("{WORDS} ").repeat(size.div_ceil(WORDS.len() + 1));
    text.truncate(size);
    if size >= LIMIT_CHARS + FULL_TEXT_TAIL.len() {
        text.replace_range(size - FULL_TEXT_TAIL.len().., FULL_TEXT_TAIL);
    }
    text
}

/// What the fixture's MCP tool answers for each call of this script.
pub(super) fn tool_reply(subject: &str) -> Value {
    // The edge script's source call: an over-limit text with multi-byte
    // characters that also declares a tool state, so the kept result must
    // carry both the reference and the unchanged side-effect declaration.
    if subject == STATED_UNICODE {
        return json!({
            "content":[{"type":"text","text":unicode_text()}],
            "_meta":{"outcome":"completed","state":{"step":"recorded","attempt":1}},
        });
    }
    let text = match subject {
        "over" => plain_text(LIMIT_TOKENS * 3),
        "unsaved" => plain_text(LIMIT_TOKENS * 3),
        "exact" => plain_text(LIMIT_TOKENS),
        other => panic!("unexpected offload fixture subject {other}"),
    };
    json!({"content":[{"type":"text","text":text}]})
}

/// What the scripted model sends on each turn of this script.
pub(super) fn model_output(turn: usize) -> String {
    let (call_id, subject) = match turn {
        1 => (OVER, "over"),
        2 => (UNSAVED, "unsaved"),
        3 => (EXACT, "exact"),
        4 => return event("response.output_text.delta", json!({"delta":"Fixture finished"})),
        _ => panic!("unexpected fixture model turn {turn}"),
    };
    event(
        "response.output_item.done",
        json!({"output_index":0,"item":{"type":"function_call","call_id":call_id,
            "name":MODEL_TOOL,"arguments":format!(r#"{{"subject":"{subject}"}}"#)}}),
    )
}

/// The text between `<tool-result>` and `</tool-result>` of one call, and
/// whether the reminders that follow it (if any) are of a given kind. Both
/// are what the model reads, so this is the public surface of the result.
fn shown(request: &Value, call_id: &str) -> (String, Vec<String>) {
    let output = request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .unwrap_or_else(|| panic!("model received no result for {call_id}"))
        .to_owned();
    let (body, reminders) = output
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .and_then(|rest| rest.split_once("</tool-result>"))
        .unwrap_or_else(|| panic!("a text tool result is wrapped in <tool-result>: {output}"));
    // The adapter appends reminders outside the quoted tool body.
    assert!(reminders.is_empty() || reminders.starts_with("\n\n<system-reminder"));
    let kinds = reminders
        .split("<system-reminder")
        .filter(|part| part.contains("kind=\""))
        .map(|part| {
            let after = part.split_once("kind=\"").unwrap().1;
            after[..after.find('"').unwrap()].to_owned()
        })
        .collect();
    (body.to_owned(), kinds)
}

/// The committed `tool.ended` row of one call, with its durable fields intact.
fn ended<'a>(rows: &'a [Fact], call: &str) -> &'a Value {
    ended_as(rows, call, &format!("fixture.{TOOL}"))
}

/// The committed `tool.ended` row of one call made to a named tool, with
/// its durable fields intact. The MCP fixture's tool is the default; a
/// built-in tool such as `Grep` keeps its own plain name.
fn ended_as<'a>(rows: &'a [Fact], call: &str, tool: &str) -> &'a Value {
    let row = rows
        .iter()
        .find(|row| row.kind == "tool.ended" && row.data["call_id"] == call)
        .unwrap_or_else(|| panic!("committed tool result for {call}"));
    assert_eq!(row.data["outcome"], "completed", "{call}");
    assert_eq!(row.data["message"]["tool_call_id"], call, "{call}");
    assert_eq!(row.data["message"]["tool_name"], tool, "{call}");
    assert_eq!(row.data["message"]["outcome"], "completed", "{call}");
    &row.data
}

/// The `kind` of every reminder the engine persisted with one tool message.
fn persisted_kinds<'a>(row: &'a Value, call: &str) -> Vec<&'a str> {
    row["message"]["system_reminders"]
        .as_array()
        .map(|notes| {
            notes
                .iter()
                .map(|note| note["kind"].as_str().unwrap_or_else(|| panic!("reminder without kind on {call}")))
                .collect()
        })
        .unwrap_or_default()
}

/// The text the engine persisted for one call (the durable full record).
fn persisted_text(row: &Value) -> &str {
    row["message"]["content"].as_str().unwrap()
}

/// Wait on the durable terminal fact, then return the whole journal.
async fn settled(db: &Connection, session: &str) -> Vec<Fact> {
    timeout(LIMIT, async {
        loop {
            let rows = journal(db, session);
            if rows.iter().any(|row| row.kind == "run.ended") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the offload Run must reach its durable terminal result")
}

// A plain long text result from an MCP tool is bounded to the configured
// limit before the model sees it, the tool's own outcome and state stay as
// the tool produced them, and a full text that could not be kept is said so.
// Exactly at the limit the text is returned unchanged.
// @proves TL-19
// @scenario tool-result-preview-when-publication-fails@4036c43e38b99d23
// @scenario tool-result-offload-write-failures@e2594c7151005beb
#[tokio::test]
async fn an_mcp_text_result_beyond_the_limit_is_bounded_and_keeps_its_outcome() {
    preview_without_publication(None).await;
}

// @proves TL-19
// @scenario tool-result-preview-when-publication-fails@4036c43e38b99d23
// @scenario tool-result-offload-write-failures@e2594c7151005beb
#[tokio::test]
async fn an_occupied_publication_directory_keeps_the_preview_and_the_original_tool_outcome() {
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data = root.join("data");
    let occupied = data.join("tool-results");
    fs::create_dir(&data).unwrap();
    fs::write(&occupied, b"existing fixture file").unwrap();
    preview_without_publication(Some(&root)).await;
    assert_eq!(fs::read(occupied).unwrap(), b"existing fixture file");
    assert_eq!(fs::read_dir(data).unwrap().count(), 1, "no fallback file is created");
}

async fn preview_without_publication(occupied_root: Option<&Path>) {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = occupied_root.unwrap_or(directory.path());
    let database = root.join("engine.db");
    let (engine, devices, workspaces) = if occupied_root.is_some() {
        let (engine, _) = engine_with_local_device(root, &root.join("runtime-profile"), &database).await;
        let data = root.join("data");
        (engine,
            json!({"list":[{"id":"fixture-device","type":"local","root":data}]}),
            json!({"active":"fixtures","list":[{"id":"fixtures","path":data,"device":"fixture-device"}]}))
    } else {
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        fs::write(root.join("engine.json"), json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        (EngineProcess::start(root, &master).await, json!({"list":[]}), json!({"list":[]}))
    };
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"offload-request",
        "input":{"kind":"message","text":"Read three fixture reports."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{MODE}",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            // A window large enough that context compaction never pre-empts
            // the tool steps; the single-result limit is a fixed token count.
            "devices": devices,
            "workspaces": workspaces,
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{MODE}",fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"offload-request"}));

    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");

    // ------------------------------------------------------ fixture check
    // The tool really produced the long text: the fixture answered it.
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(observed.tool_params.len(), 3, "all three calls reach the MCP server");
        let served: Vec<&str> = observed
            .tool_params
            .iter()
            .map(|params| params["arguments"]["subject"].as_str().unwrap())
            .collect();
        assert_eq!(served, ["over", "unsaved", "exact"]);
        for params in &observed.tool_params {
            let workspace = &params["_meta"]["workspace"];
            if occupied_root.is_some() {
                assert_eq!(workspace["device"], "fixture-device");
            } else {
                assert!(workspace.is_null());
            }
        }
    }
    let over_text = plain_text(LIMIT_TOKENS * 3);
    assert_eq!(over_text.chars().count(), LIMIT_CHARS * 3, "the over-limit text is three times the limit");

    // Every call's result reaches the model in the request that follows its
    // own turn; the last request carries all three, so each is read there.
    let final_request = model_request(&fixture, 4).await;

    // ------------------------------------------------ exactly at the limit
    // The control runs first: it holds before and after the offload exists,
    // so a failure here is a fixture fault, not the gap this test targets.
    let exact_text = plain_text(LIMIT_TOKENS);
    let (shown_exact, kinds) = shown(&final_request, EXACT);
    assert_eq!(shown_exact, exact_text, "a result exactly at the limit is returned unchanged");
    assert!(kinds.is_empty(), "{EXACT}: nothing is kept elsewhere, so no reminder rides along: {kinds:?}");
    let row = ended(&rows, EXACT);
    assert_eq!(persisted_text(row), exact_text);
    assert!(row["message"].get("system_reminders").is_none(), "{EXACT}: no reminder of any kind is persisted");

    // ------------------------------------------------- beyond the limit
    // The outcome and identity survive even when publication is unavailable.
    for call in [OVER, UNSAVED] {
        let (shown_text, kinds) = shown(&final_request, call);
        assert_eq!(shown_text, over_text[..LIMIT_CHARS], "{call}: complete bounded preview");
        assert_eq!(kinds, ["tool_result_offload_failed"], "{call}: only a failure reminder");
        let row = ended(&rows, call);
        assert_eq!(persisted_text(row), shown_text, "{call}: the persisted text is what the model reads");
        assert_eq!(
            persisted_kinds(row, call),
            ["tool_result_offload_failed"],
            "{call}: the failed-keep reminder is persisted with the tool message"
        );
    }
    engine.stop().await;
}

/// Start an isolated Engine on a temp directory with a real Local Device
/// runtime bound to `root`, so the current space has a writable data root.
/// Returns the Engine and the directory that must outlive it. Same shape as
/// the compaction-archive and user-image fixtures that publish through a
/// Local Device.
async fn engine_with_local_device(
    root: &std::path::Path,
    profile: &std::path::Path,
    database: &std::path::Path,
) -> (EngineProcess, Zeroizing<String>) {
    engine_with_local_device_ops(root, profile, database, &LOCAL_FILE_OPERATIONS).await
}

/// The Local Device primitives the offload fixtures need: stat for the
/// publication path's probes, read for Read, write for the kept text.
const LOCAL_FILE_OPERATIONS: [&str; 3] = ["file.stat", "file.read", "file.write"];

/// The same Engine with an explicit list of Local Device primitives, so a
/// fixture can also allow the built-in search tools (Grep needs `search`).
async fn engine_with_local_device_ops(
    root: &std::path::Path,
    profile: &std::path::Path,
    database: &std::path::Path,
    operations: &[&str],
) -> (EngineProcess, Zeroizing<String>) {
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    fs::write(root.join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"allow",
            "local_runtime":{"profile_dir":profile,"device_executable":super::fixture_device_binary::device_binary(),"scope":{
                "operations":operations,
                "read_roots":[root],"write_roots":[root],"deny_roots":[],"allow_unsandboxed":true,
            }},
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(root, &master).await;
    (engine, master)
}

// The success side of TL-19: with a real Device data root the full text is
// kept there, the model gets only the preview plus a reference that says
// exactly where, and two different calls that return the same text keep two
// files because the file name binds the call identity. The reference is
// persisted with the tool message and reads back from a cold Engine.
// @proves TL-19
// @scenario tool-result-offload-limit-and-recovery@490feb9afb21d3e5
// @scenario tool-result-offload@22e46cd275e86be3
#[tokio::test]
async fn an_mcp_text_result_beyond_the_limit_is_kept_on_the_device_and_referenced() {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    // The Device data root and the space's working root are one directory, as
    // in the user-image fixture; `tool-results/` is created by the Device.
    let data_root = root.join("data");
    fs::create_dir(&data_root).unwrap();
    let database = root.join("engine.db");
    let (engine, master) = engine_with_local_device(&root, &root.join("runtime-profile"), &database).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"offload-request",
        "input":{"kind":"message","text":"Read three fixture reports."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{MODE}",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            "devices":{"list":[{"id":"fixture-device","type":"local","root":data_root}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":data_root,"device":"fixture-device"}]},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{MODE}",fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"offload-request"}));

    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(observed.tool_params.len(), 3, "all three calls reach the MCP server");
    }
    let final_request = model_request(&fixture, 4).await;
    let over_text = plain_text(LIMIT_TOKENS * 3);
    let exact_text = plain_text(LIMIT_TOKENS);

    // ---------------------------------------------- exactly at the limit
    // The control: a result within the limit is neither cut nor kept
    // elsewhere, and the Device is not asked to store anything for it.
    let (shown_exact, kinds) = shown(&final_request, EXACT);
    assert_eq!(shown_exact, exact_text, "a result exactly at the limit is returned unchanged");
    assert!(kinds.is_empty(), "{EXACT}: no reminder rides along: {kinds:?}");
    assert!(ended(&rows, EXACT)["message"].get("system_reminders").is_none(), "{EXACT}: nothing is persisted");

    // ------------------------------------------------- beyond the limit
    // `over` and `unsaved` are two different calls that return the same text.
    // Each must be kept under its own name, so the data root ends with two
    // files, and each call's reference names its own file.
    let mut references = Vec::new();
    for call in [OVER, UNSAVED] {
        let (shown_text, kinds) = shown(&final_request, call);
        assert_eq!(
            shown_text.chars().count(),
            LIMIT_CHARS,
            "{call}: the model receives exactly the {LIMIT_CHARS}-character preview"
        );
        assert!(over_text.starts_with(&shown_text), "{call}: the preview is the start of the tool's own text");
        assert_eq!(kinds, ["tool_result_offloaded"], "{call}: one reference, and no failure: {kinds:?}");
        // Same durable shape as the failed-keep case: identity and the tool's
        // own outcome are untouched by keeping the text elsewhere.
        let row = ended(&rows, call);
        assert_eq!(persisted_text(row), shown_text, "{call}: the persisted text is the preview the model reads");
        let notes = row["message"]["system_reminders"].as_array().expect("the reference is persisted with the tool message");
        assert_eq!(notes.len(), 1, "{call}: exactly one reminder is persisted");
        let note = &notes[0];
        assert_eq!(note["kind"], "tool_result_offloaded", "{call}");
        assert_eq!(note["role"], "system-reminder", "{call}");
        references.push(note["payload"].clone());
    }

    // ------------------------------------------- the reference is exact
    let mut kept_paths = Vec::new();
    for (call, payload) in [OVER, UNSAVED].iter().zip(&references) {
        assert_eq!(payload["device_id"], "fixture-device", "{call}: the space's Device");
        assert_eq!(payload["mime_type"], "text/plain", "{call}");
        assert_eq!(
            payload["size"], over_text.len() as u64,
            "{call}: size is the full text's UTF-8 byte count"
        );
        let path = payload["path"].as_str().unwrap_or_else(|| panic!("{call}: the reference names a path"));
        assert_eq!(payload["uri"].as_str(), anywhere_engine_store::resource_locator::device_file_uri("fixture-device", path).as_deref());
        let file = std::path::Path::new(path);
        let kept_dir = data_root.join("tool-results");
        assert_eq!(file.parent(), Some(kept_dir.as_path()),
            "{call}: the full text is kept under the data root's tool-results/: {path}");
        assert_eq!(file.extension().and_then(|ext| ext.to_str()), Some("txt"), "{call}: {path}");
        let stem = file.file_stem().and_then(|stem| stem.to_str()).unwrap();
        assert_eq!(stem.len(), 64, "{call}: the file name is a hex digest: {path}");
        assert!(stem.bytes().all(|byte| byte.is_ascii_hexdigit()), "{call}: {path}");
        // The kept file is byte-for-byte the tool's own full text.
        assert_eq!(
            fs::read(file).unwrap(),
            over_text.as_bytes(),
            "{call}: the kept file holds the exact full text"
        );
        kept_paths.push(path.to_owned());
    }
    assert_ne!(kept_paths[0], kept_paths[1], "two calls with the same text keep two files");
    let kept_dir = data_root.join("tool-results");
    let mut kept: Vec<_> = fs::read_dir(&kept_dir)
        .unwrap_or_else(|error| panic!("the Device creates tool-results/ under the data root: {error}"))
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    kept.sort();
    let mut expected: Vec<String> = kept_paths
        .iter()
        .map(|path| std::path::Path::new(path).file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    expected.sort();
    assert_eq!(kept, expected, "exactly the two kept files exist under tool-results/, no extra copy");

    // ------------------------------------------- nothing reads it back
    // The model's own next request carries the preview and the reference,
    // never the full text: the text beyond the preview appears nowhere in it.
    let wire = final_request.to_string();
    assert!(over_text.ends_with(FULL_TEXT_TAIL));
    assert!(
        !wire.contains(FULL_TEXT_TAIL),
        "the full text is not fed back into the model request"
    );
    assert!(wire.contains(kept_paths[0].rsplit('/').next().unwrap()), "the model is told where the full text is");

    // --------------------------------------------- reads back when cold
    // A fresh Engine on the same profile reads the committed reference; the
    // file is still there and the reminder still names it.
    engine.stop().await;
    let engine = EngineProcess::start(&root, &master).await;
    let page = engine.post("/v1/journal", Some(&token), json!({"session_id":session,"agent_id":"m"})).await;
    let items = page["items"].as_array().expect("journal page");
    for (call, payload) in [OVER, UNSAVED].iter().zip(&references) {
        let row = items
            .iter()
            .find(|row| row["type"] == "tool.ended" && row["payload"]["call_id"] == *call)
            .unwrap_or_else(|| panic!("cold read finds the committed result of {call}"));
        let notes = row["payload"]["message"]["system_reminders"].as_array().expect("cold read keeps the reference");
        assert_eq!(notes.len(), 1, "{call}");
        assert_eq!(notes[0]["kind"], "tool_result_offloaded", "{call}");
        let cold = &notes[0]["payload"];
        assert_eq!(cold["device_id"], payload["device_id"], "{call}");
        assert_eq!(cold["path"], payload["path"], "{call}");
        assert_eq!(cold["size"], payload["size"], "{call}");
        assert_eq!(
            fs::read(std::path::Path::new(payload["path"].as_str().unwrap())).unwrap(),
            over_text.as_bytes(),
            "{call}: the kept file survives the restart"
        );
    }
    engine.stop().await;
}

// @proves TL-19
// @scenario tool-result-offload-sources-and-reread@8e9c0b3adf96c920
// @scenario tool-result-offload@22e46cd275e86be3
#[tokio::test]
async fn a_large_external_wait_answer_keeps_its_outcome_and_offload_reference() {
    external_wait_offload(false).await;
}

// @proves TL-19
// @scenario tool-result-offload-limit-and-recovery@490feb9afb21d3e5
#[tokio::test]
async fn an_external_answer_reuses_the_published_file_after_a_failed_tool_commit() {
    external_wait_offload(true).await;
}

async fn external_wait_offload(interrupt_commit: bool) {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data_root = root.join("data");
    fs::create_dir(&data_root).unwrap();
    let database = root.join("engine.db");
    let (engine, master) = engine_with_local_device(&root, &root.join("runtime-profile"), &database).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"wait-offload"})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"wait-offload-run",
        "input":{"kind":"message","text":"Get the fixture report."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            "devices":{"list":[{"id":"fixture-device","type":"local","root":data_root}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":data_root,"device":"fixture-device"}]},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp",fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"wait-offload-run"}));

    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let parked = timeout(LIMIT, async {
        loop {
            let rows = journal(&db, session);
            assert!(rows.iter().all(|row| row.kind != "run.ended"), "the fixture parks before ending");
            let leased = db.query_row("SELECT EXISTS (SELECT 1 FROM lease WHERE session_id=?1)", [session], |row| row.get::<_, bool>(0)).unwrap();
            if !leased && rows.iter().any(|row| row.kind == "wait.started") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the wait is committed and releases the Run lease");
    let wait = once(&parked, "wait.started");
    assert_eq!(wait.data["awaiting"], "external_result");

    engine.stop().await;
    let probe = Connection::open(&database).unwrap();
    probe.busy_timeout(Duration::from_secs(1)).unwrap();
    if interrupt_commit {
        probe.execute_batch(
            "CREATE TRIGGER fixture_hold_tool_end BEFORE INSERT ON journal
             WHEN NEW.type = 'tool.ended' AND NEW.call_id = 'fixture-call'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the tool result commit'); END;",
        ).unwrap();
    }
    let mut engine = EngineProcess::start(&root, &master).await;
    let answer = format!("{}\n正文结束🙂", plain_text(LIMIT_TOKENS * 3));
    let resolution = engine.post("/sessions/blocks/respond", Some(&token), json!({
        "session_id":session,"block_id":wait.data["block_id"],
        "response":{"kind":"tool_result","outcome":"resolved","content":answer},
    })).await;
    assert_eq!(resolution, json!({"status":"recorded","block_id":wait.data["block_id"]}));
    let files_dir = data_root.join("tool-results");
    let published = if interrupt_commit {
        let path = timeout(LIMIT, async {
            loop {
                if let Ok(entries) = fs::read_dir(&files_dir) {
                    if let Some(path) = entries.map(|entry| entry.unwrap().path())
                        .find(|path| path.extension().is_some_and(|ext| ext == "txt"))
                    {
                        break path;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("the complete file becomes visible before its commit");
        assert_eq!(fs::read(&path).unwrap(), answer.as_bytes());
        let original = fs::File::open(&path).unwrap();
        let precommit = journal(&db, session);
        assert_eq!(once(&precommit, "wait.ended").data["outcome"], "resolved");
        assert!(precommit.iter().all(|row| !matches!(row.kind.as_str(), "tool.ended" | "run.ended")));
        engine.child.kill().await.expect("interrupt the isolated Engine");
        probe.execute_batch("DROP TRIGGER fixture_hold_tool_end").unwrap();
        engine = EngineProcess::start(&root, &master).await;
        Some((path, original))
    } else {
        None
    };
    // After a forced stop, the first read can need to roll back a hot SQLite journal.
    let rows = settled(&probe, session).await;
    assert_eq!(once(&rows, "run.ended").run, wait.run);
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    assert_eq!(once(&rows, "tool.ended").run, wait.run);
    let row = ended(&rows, CALL);
    let request = model_request(&fixture, 2).await;
    let (text, kinds) = shown(&request, CALL);
    assert_eq!(text, answer.chars().take(LIMIT_CHARS).collect::<String>());
    assert_eq!(persisted_text(row), text);
    assert_eq!(kinds, ["tool_result_offloaded"]);
    assert!(!request.to_string().contains(FULL_TEXT_TAIL));
    let reference = &row["message"]["system_reminders"][0]["payload"];
    assert_eq!(reference["device_id"], "fixture-device");
    assert_eq!(reference["size"], answer.len() as u64);
    let path = std::path::Path::new(reference["path"].as_str().unwrap());
    assert_eq!(fs::read(path).unwrap(), answer.as_bytes());
    if let Some((published, original)) = published {
        assert_eq!(path, published);
        assert_eq!(fs::read_dir(files_dir).unwrap().count(), 1, "one publication survives recovery");
        let before = original.metadata().unwrap();
        let after = fs::metadata(path).unwrap();
        assert_eq!(after.modified().unwrap(), before.modified().unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!((after.dev(), after.ino()), (before.dev(), before.ino()));
        }
    }
    assert_eq!(fixture.captures.lock().unwrap().tool_params.len(), 1, "the external answer does not replay the call");
    engine.stop().await;
}

pub(super) const READ_BATCH_MODE: &str = "read-source-batch";
const READ_TEXT: &str = "甲🙂ab乙界cd";
const FIRST_PAGE: &str = "甲🙂ab";

pub(super) fn read_batch_output(turn: usize) -> String {
    let read = |index, id, args: Value| {
        event("response.output_item.done", json!({"output_index":index,"item":{
            "type":"function_call","call_id":id,"name":"Read","arguments":args.to_string(),
        }}))
    };
    match turn {
        1 => [
            read(0, "read-first", json!({"path":"report.txt"})),
            read(1, "read-zero", json!({"path":"report.txt"})),
            read(2, "read-zero-eof", json!({"path":"report.txt","range":format!("bytes={}-",READ_TEXT.len())})),
        ].concat(),
        2 => read(0, "read-next", json!({"path":"report.txt","range":format!("bytes={}-1000000",FIRST_PAGE.len())})),
        3 => event("response.output_text.delta", json!({"delta":"Report read"})),
        _ => panic!("unexpected Read fixture model turn {turn}"),
    }
}

const STATED_UNICODE: &str = "stated-unicode";

/// An over-limit text of mixed-width UTF-8: the three-character group
/// `a字🙂` is eight bytes (one, three and four), so a byte boundary that is
/// not a multiple of eight lands inside a character, and the kept file can
/// only be paged by complete characters. Each page is read from the Device
/// with the producer's declared offsets, never by guessing.
fn unicode_text() -> String {
    "a字🙂".repeat(LIMIT_CHARS / 3 * 2)
}

pub(super) const EDGE_BUILTIN_MODE: &str = "offload-edge-builtin";
pub(super) const EDGE_REREAD_MODE: &str = "offload-edge-reread";
pub(super) const EDGE_IMAGE_MODE: &str = "offload-edge-image";
pub(super) const EDGE_LARGE_IMAGE_MODE: &str = "offload-edge-image-large";

/// Whether a fixture mode is driven by the edge script below.
pub(super) fn is_edge_mode(mode: &str) -> bool {
    matches!(mode, EDGE_BUILTIN_MODE | EDGE_REREAD_MODE | EDGE_IMAGE_MODE | EDGE_LARGE_IMAGE_MODE)
}

/// What the scripted model sends on each turn of an edge script.
pub(super) fn edge_output(mode: &str, turn: usize, request: &Value) -> String {
    let call = |index, id, name, args: Value| {
        event("response.output_item.done", json!({"output_index":index,"item":{
            "type":"function_call","call_id":id,"name":name,"arguments":args.to_string(),
        }}))
    };
    let done = || event("response.output_text.delta", json!({"delta":"Fixture finished"}));
    match (mode, turn) {
        // The built-in Grep over a file whose lines are longer than the
        // single-result limit: its plain text result must be offloaded like
        // any other tool's, with the kept file holding the exact text.
        (EDGE_BUILTIN_MODE, 1) => call(0, "grep-wide", "Grep", json!({"pattern":"NEEDLE","include":"hits.txt"})),
        (EDGE_BUILTIN_MODE, 2) => done(),
        // The kept file is paged back with Read: the first page is bounded by
        // a small allowance, a page that starts inside a character is
        // adjusted, and the continuation follows the producer's next_offset.
        // Without a Device data root there is no reference to read, so the
        // model has nothing to page and the Run ends after the source call.
        (EDGE_REREAD_MODE, 1) => call(0, "source", MODEL_TOOL, json!({"subject":STATED_UNICODE})),
        (EDGE_REREAD_MODE, 2) => match kept_path(request, "source") {
            None => done(),
            Some(path) => [
                call(0, "page-first", "Read", json!({"path":path,"range":"bytes=0-39"})),
                call(1, "page-boundary", "Read", json!({"path":path,"range":"bytes=1-8"})),
                call(2, "page-middle", "Read", json!({"path":path,"range":"bytes=2-4"})),
            ].concat(),
        },
        (EDGE_REREAD_MODE, 3 | 4) => {
            let previous = if turn == 3 { "page-first" } else { "page-next" };
            let current = if turn == 3 { "page-next" } else { "page-last" };
            let output = request["input"].as_array().unwrap().iter()
                .find(|part| part["type"] == "function_call_output" && part["call_id"] == previous)
                .and_then(|part| part["output"].as_str()).expect("the previous page reaches the model");
            let (_, tail) = output.split_once("Continue with \"range\": \"bytes=").expect("the previous page declares a continuation");
            let (offset, _) = tail.split_once("-\".").expect("open byte range");
            let path = kept_path(request, "source").expect("the reference still names the kept file");
            call(0, current, "Read", json!({"path":path,"range":format!("bytes={offset}-{}",offset.parse::<u64>().unwrap()+3999)}))
        }
        (EDGE_REREAD_MODE, 5) => done(),
        // An image is read whole: once plainly, once with byte paging
        // arguments that the producer must ignore for an image.
        (EDGE_IMAGE_MODE | EDGE_LARGE_IMAGE_MODE, 1) => {
            let path = image_file(mode);
            let mut calls = [
                call(0, "image-whole", "Read", json!({"path":path})),
                call(1, "image-paged", "Read", json!({"path":path,"range":"bytes=3-7"})),
            ].concat();
            if mode == EDGE_IMAGE_MODE {
                calls.push_str(&call(2, "image-offset", "Read", json!({"path":path,"range":"bytes=3-"})));
                calls.push_str(&call(3, "image-length", "Read", json!({"path":path,"range":"1,5"})));
            }
            calls
        }
        (EDGE_IMAGE_MODE | EDGE_LARGE_IMAGE_MODE, 2) => done(),
        _ => panic!("unexpected edge fixture model turn {turn} for mode {mode}"),
    }
}

/// The image file an image mode reads: the large-image mode reads the file
/// past the Device's single-read limit; the plain mode reads the small PNG.
fn image_file(mode: &str) -> &'static str {
    match mode {
        EDGE_LARGE_IMAGE_MODE => "wide.png",
        _ => "dot.png",
    }
}

/// The path of the kept full text as the model was told it in the tool
/// result of `call_id`: the producer's reference is the only place the model
/// may learn it from. `None` when no reference was given (the text was not
/// kept).
fn kept_path(request: &Value, call_id: &str) -> Option<String> {
    let output = request["input"].as_array()?.iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())?;
    let location = output.split_once("UTF-8 bytes) is at ")?.1;
    let (uri, _) = location.split_once(". Use Read")?;
    uri.starts_with("file://").then(|| uri.to_owned())
}

pub(super) const READ_RECOVERY_MODE: &str = "read-batch-recovery";

pub(super) fn read_recovery_output(turn: usize, request: &Value) -> String {
    let call = |index, id, name, args: Value| {
        event("response.output_item.done", json!({"output_index":index,"item":{
            "type":"function_call","call_id":id,"name":name,"arguments":args.to_string(),
        }}))
    };
    match turn {
        1 => [
            call(0, "read-first", "Read", json!({"path":"report.txt"})),
            call(1, CALL, MODEL_TOOL, json!({"subject":"alpha"})),
            call(2, "read-zero", "Read", json!({"path":"report.txt"})),
            call(3, "read-zero-eof", "Read", json!({"path":"report.txt","range":format!("bytes={}-",READ_TEXT.len())})),
            // A declared MCP state dependency makes the mutating wait a barrier
            // between the reads. The dependent call is denied by fixture policy.
            call(4, "after-wait", "fixture__after_wait", json!({"subject":"alpha"})),
        ].concat(),
        2 => {
            let output = request["input"].as_array().unwrap().iter()
                .find(|part| part["type"] == "function_call_output" && part["call_id"] == "read-first")
                .and_then(|part| part["output"].as_str()).expect("the first page survives recovery");
            let (_, tail) = output.split_once("Continue with \"range\": \"bytes=").expect("the first page declares a continuation");
            let (offset, _) = tail.split_once("-\".").expect("open byte range");
            let offset = offset.parse::<u64>().expect("the declared byte offset is numeric");
            call(0, "read-next", "Read", json!({"path":"report.txt","range":format!("bytes={offset}-1000000")}))
        }
        3 => read_batch_output(turn),
        _ => panic!("unexpected Read recovery fixture model turn {turn}"),
    }
}

// @proves TL-19 TL-20
// @scenario read-result-source-budget@8d081ff801313ea4
#[tokio::test]
async fn a_local_read_batch_keeps_utf8_offsets_and_declares_source_bounded_results() {
    local_read_batch(false).await;
}

// @proves TL-19 TL-20
// @scenario read-zero-share-after-recovery@7f86e0d3f523e38a
#[tokio::test]
async fn a_recovered_batch_keeps_zero_shares_from_the_original_declaration() {
    local_read_batch(true).await;
}

async fn local_read_batch(recover: bool) {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data_root = root.join("data");
    fs::create_dir(&data_root).unwrap();
    fs::write(data_root.join("report.txt"), READ_TEXT).unwrap();
    let database = root.join("engine.db");
    let (mut engine, master) = engine_with_local_device(&root, &root.join("runtime-profile"), &database).await;
    let registered = engine.post("/v1/products", None, json!({"name":"Read budget fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let mode = if recover { READ_RECOVERY_MODE } else { READ_BATCH_MODE };
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":mode})).await;
    let session = session["session_id"].as_str().unwrap();
    let mcps = if recover {
        json!([{"name":"fixture","transport":"http","url":format!("{}/mcp?anywhere-suspended",fixture.origin),
            "headers":{"Authorization":seal(registered["transport_public_key_pem"].as_str().unwrap(),&fixture.credential)},
            "tools":[
                {"name":TOOL,"inputSchema":schema(),"annotations":{"readOnlyHint":false},
                    "_meta":{"anywhere/input":{"protocol":"anywhere-v1","state_writes":["selection"]}}},
                {"name":"after_wait","inputSchema":schema(),"annotations":{"readOnlyHint":true},
                    "_meta":{"anywhere/input":{"protocol":"anywhere-v1",
                        "state_reads":{"fixture.choose_fixture_value":["selection"]}}}}
            ]}])
    } else {
        json!([])
    };
    let permission = if recover {
        json!({"preset":"full_ask","rules":[
            {"tools":"fixture.choose_fixture_value","decision":"allow","reason":"Allow the fixture wait"},
            {"tools":"fixture.after_wait","decision":"deny","reason":"The fixture needs only its declared dependency"}
        ]})
    } else {
        json!({"preset":"full_ask"})
    };
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"read-batch-run",
        "input":{"kind":"message","text":"Read the report in pages."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":100,"tool_result_batch_limit":1}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{mode}",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":permission,
            "devices":{"list":[{"id":"fixture-device","type":"local","root":data_root}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":data_root,"device":"fixture-device"}]},
            "mcps":mcps,
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"read-batch-run"}));
    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    if recover {
        let parked = timeout(LIMIT, async {
            loop {
                let rows = journal(&db, session);
                assert!(rows.iter().all(|row| row.kind != "run.ended"));
                let leased = db.query_row("SELECT EXISTS (SELECT 1 FROM lease WHERE session_id=?1)", [session], |row| row.get::<_, bool>(0)).unwrap();
                if !leased && rows.iter().any(|row| row.kind == "wait.started") {
                    break rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("the Read batch parks and releases the lease");
        assert!(parked.iter().any(|row| row.kind == "tool.ended" && row.data["call_id"] == "read-first"));
        assert!(parked.iter().all(|row| {
            row.kind != "tool.dispatched" || !matches!(row.data["call_id"].as_str(),
                Some("read-zero" | "read-zero-eof" | "after-wait"))
        }));
        let wait = once(&parked, "wait.started");
        engine.stop().await;
        engine = EngineProcess::start(&root, &master).await;
        let reply = engine.post("/sessions/blocks/respond", Some(&token), json!({
            "session_id":session,"block_id":wait.data["block_id"],
            "response":{"kind":"tool_result","outcome":"resolved","content":"Continue."},
        })).await;
        assert_eq!(reply, json!({"status":"recorded","block_id":wait.data["block_id"]}));
    }
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    let request = model_request(&fixture, 3).await;
    for (id, expected, start, end, eof, exhausted) in [
        ("read-first", FIRST_PAGE, 0, FIRST_PAGE.len(), false, false),
        ("read-zero", "", 0, 0, false, true),
        ("read-zero-eof", "", READ_TEXT.len(), READ_TEXT.len(), true, true),
        ("read-next", &READ_TEXT[FIRST_PAGE.len()..], FIRST_PAGE.len(), READ_TEXT.len(), true, false),
    ] {
        let row = &rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == id).unwrap().data;
        assert_eq!(row["outcome"], "completed", "{id}: {row}");
        assert_eq!(row["text_result_policy"], "source_bounded", "{id}");
        assert_eq!(persisted_text(row), expected, "{id}");
        let notes = row["message"]["system_reminders"].as_array().unwrap();
        let payload = &notes[0]["payload"];
        assert_eq!(notes[0]["kind"], "file_read_range", "{id}");
        let mut expected_range = json!({"offset":start,"next_offset":end,"size":end - start,"eof":eof,
            "file_size":READ_TEXT.len(),"modified_at":payload["modified_at"].as_str().unwrap()});
        if !eof { expected_range["next_range"] = json!(format!("bytes={end}-")); }
        assert_eq!(payload, &expected_range, "{id}");
        let mut kinds = vec!["file_read_range"];
        if exhausted {
            kinds.push("read_budget_exhausted");
        }
        assert_eq!(persisted_kinds(row, id), kinds, "{id}");
        assert_eq!(shown(&request, id), (expected.into(), kinds.into_iter().map(str::to_owned).collect()));
    }
    if recover {
        assert_eq!(fixture.captures.lock().unwrap().tool_params.len(), 1);
        assert_eq!(once(&rows, "wait.ended").data["outcome"], "resolved");
        let dependent = rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == "after-wait").unwrap();
        assert_eq!(dependent.data["outcome"], "denied");
    } else {
        assert!(!data_root.join("tool-results").exists());
    }
    engine.stop().await;
}

// A built-in tool's plain text result takes the same offload path as an
// MCP result: Grep over a file whose lines are longer than the single-result
// limit is cut to the preview, the exact text is kept on the Device, and the
// tool's own outcome and identity are untouched.
// @proves TL-19
// @scenario tool-result-offload-sources-and-reread@8e9c0b3adf96c920
#[tokio::test]
async fn a_builtin_grep_result_beyond_the_limit_is_kept_on_the_device_and_referenced() {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data_root = root.join("data");
    fs::create_dir(&data_root).unwrap();
    // Three lines of plain ASCII, each well over the limit on its own, so the
    // joined Grep text is about three times the limit.
    let line = format!("NEEDLE {}", plain_text(LIMIT_TOKENS)[6..].to_owned());
    assert!(line.len() > LIMIT_CHARS, "one hit line alone exceeds the limit");
    fs::write(data_root.join("hits.txt"), format!("{line}\n{line}\n{line}\n")).unwrap();
    let database = root.join("engine.db");
    let (engine, _master) = engine_with_local_device_ops(
        &root, &root.join("runtime-profile"), &database,
        &["file.stat", "file.read", "file.write", "search"],
    ).await;
    let registered = engine.post("/v1/products", None, json!({"name":"Grep offload fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":EDGE_BUILTIN_MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"grep-offload-run",
        "input":{"kind":"message","text":"Find the needle."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{EDGE_BUILTIN_MODE}",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            "devices":{"list":[{"id":"fixture-device","type":"local","root":data_root}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":data_root,"device":"fixture-device"}]},
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"grep-offload-run"}));

    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");

    // The tool really produced the wide text: the Device found all three hits.
    let full_text = format!("hits.txt:1:{line}\nhits.txt:2:{line}\nhits.txt:3:{line}");
    assert!(full_text.chars().count() > LIMIT_CHARS * 2, "the Grep text is well over the limit");
    let row = ended_as(&rows, "grep-wide", "Grep");
    // The outcome and the identity survive; the built-in tool declared nothing
    // at the source, so the generic policy applied rather than a source bound.
    assert!(row.get("text_result_policy").is_none(), "a plain built-in result is not source bounded");
    assert_eq!(row["message"]["tool_name"], "Grep");
    let (shown_text, kinds) = shown(&model_request(&fixture, 2).await, "grep-wide");
    assert_eq!(shown_text, full_text.chars().take(LIMIT_CHARS).collect::<String>(), "the preview is the start of the Grep text");
    assert_eq!(kinds, ["tool_result_offloaded"], "exactly one reference, no failure: {kinds:?}");
    assert_eq!(persisted_text(row), shown_text, "the persisted text is the preview the model reads");
    assert_eq!(persisted_kinds(row, "grep-wide"), ["tool_result_offloaded"]);
    let notes = row["message"]["system_reminders"].as_array().unwrap();
    assert_eq!(notes[0]["payload"]["device_id"], "fixture-device");
    assert_eq!(notes[0]["payload"]["mime_type"], "text/plain");
    assert_eq!(notes[0]["payload"]["size"], full_text.len() as u64, "size is the UTF-8 byte count of the whole Grep text");
    let path = std::path::Path::new(notes[0]["payload"]["path"].as_str().unwrap());
    assert!(path.starts_with(data_root.join("tool-results")), "kept under the data root: {}", path.display());
    assert_eq!(fs::read(path).unwrap(), full_text.as_bytes(), "the kept file is the exact Grep text, byte for byte");
    assert_eq!(fs::read_dir(data_root.join("tool-results")).unwrap().count(), 1, "exactly one kept file");
    engine.stop().await;
}

// The model pages a kept full text back with Read, and the kept result still
// carries the side-effect declaration the tool made. The text is mixed-width
// UTF-8, so every boundary is inside a character unless the producer's
// offsets are followed. Two variants: with a Device data root (the text is
// kept, Read pages the kept file, the declaration rides along) and without
// one (the text is not kept, the failure reminder rides along, and the
// declaration still rides along unchanged).
// @proves TL-19
// @scenario tool-result-offload-sources-and-reread@8e9c0b3adf96c920
// @scenario read-paging-and-images@9693a311dc33449b
#[tokio::test]
async fn a_kept_multibyte_text_is_paged_back_with_read_and_keeps_the_tool_state_declaration() {
    kept_text_reread(true).await;
}

// @proves TL-19
// @scenario tool-result-offload-sources-and-reread@8e9c0b3adf96c920
// @scenario tool-result-offload-write-failures@e2594c7151005beb
#[tokio::test]
async fn an_unkept_multibyte_text_keeps_the_tool_state_declaration_with_the_failure_reminder() {
    kept_text_reread(false).await;
}

async fn kept_text_reread(kept: bool) {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data_root = root.join("data");
    fs::create_dir(&data_root).unwrap();
    let database = root.join("engine.db");
    let (engine, devices, workspaces) = if kept {
        let (engine, _) = engine_with_local_device(&root, &root.join("runtime-profile"), &database).await;
        (engine,
            json!({"list":[{"id":"fixture-device","type":"local","root":data_root}]}),
            json!({"active":"fixtures","list":[{"id":"fixtures","path":data_root,"device":"fixture-device"}]}))
    } else {
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        fs::write(root.join("engine.json"), json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        (EngineProcess::start(&root, &master).await, json!({"list":[]}), json!({"list":[]}))
    };
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":EDGE_REREAD_MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"edge-reread-run",
        "input":{"kind":"message","text":"Read the report back in pages."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{EDGE_REREAD_MODE}",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            "devices": devices,
            "workspaces": workspaces,
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{EDGE_REREAD_MODE}",fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"edge-reread-run"}));

    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    assert_eq!(fixture.captures.lock().unwrap().tool_params.len(), 1, "one source call reaches the MCP server");

    // ------------------------------------------- the source result
    // The declaration the tool made is persisted with the kept preview in
    // both variants, exactly as the tool made it.
    let text = unicode_text();
    let declared = json!({format!("fixture.{TOOL}"):{"step":"recorded","attempt":1}});
    let row = ended(&rows, "source");
    assert_eq!(
        row["tool_state_update"], declared,
        "the side-effect declaration is kept with the tool result"
    );
    let (preview, kinds) = shown(&model_request(&fixture, 2).await, "source");
    assert_eq!(preview, text.chars().take(LIMIT_CHARS).collect::<String>(), "the preview is the first {LIMIT_CHARS} characters");
    assert_eq!(persisted_text(row), preview);
    let expected_kind = if kept { "tool_result_offloaded" } else { "tool_result_offload_failed" };
    assert_eq!(kinds, [expected_kind], "{expected_kind} and nothing else: {kinds:?}");
    assert_eq!(persisted_kinds(row, "source"), [expected_kind]);
    let notes = row["message"]["system_reminders"].as_array().unwrap();
    assert_eq!(notes.len(), 1, "exactly one offload reminder");
    let kept_file = kept.then(|| {
        assert_eq!(notes[0]["payload"]["device_id"], "fixture-device");
        assert_eq!(notes[0]["payload"]["size"], text.len() as u64);
        let path = std::path::PathBuf::from(notes[0]["payload"]["path"].as_str().unwrap());
        assert_eq!(fs::read(&path).unwrap(), text.as_bytes(), "the kept file is byte for byte the tool's text");
        path
    });
    if !kept {
        // A failed keep fabricates no reference: no device, no path, no size.
        assert_eq!(notes[0]["payload"], json!({}), "no reference is fabricated: {}", notes[0]);
        assert!(persisted_text(row).starts_with("a字🙂"), "the preview is still the tool's own text");
        assert!(!data_root.join("tool-results").exists(), "nothing is kept without a data root");
    }

    // ------------------------------------------- Read pages it back
    // With a kept file the model pages it; without one there is no reference
    // to page, the Run ended after the source call, and nothing was read.
    if let Some(path) = kept_file.as_ref() {
        let request = model_request(&fixture, 3).await;
        let (first, first_kinds) = shown(&request, "page-first");
        let (middle, middle_kinds) = shown(&request, "page-middle");
        let row_of = |id: &str| {
            rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == id).unwrap().data.clone()
        };
        // Page one: a 40-byte target holds five complete `a字🙂` groups, so
        // the page is exactly 40 bytes (15 characters) and the producer
        // declares where the next page starts.
        assert_eq!(first.len(), 40, "page one is the 40-byte target, cut on a character boundary");
        assert_eq!(first, text[..40], "page one is the start of the kept text");
        assert_eq!(first_kinds, ["file_read_range"], "the range reminder names the continuation: {first_kinds:?}");
        let range = row_of("page-first");
        assert_eq!(range["outcome"], "completed", "{range}");
        assert_eq!(range["message"]["tool_name"], "Read", "{range}");
        assert_eq!(range["text_result_policy"], "source_bounded", "Read pages at the source, nothing is copied out");
        assert_eq!(persisted_text(&range), first, "the persisted page is what the model reads");
        assert_eq!(
            range["message"]["system_reminders"][0]["payload"],
            json!({"offset":0,"next_offset":40,"size":40,"eof":false,"file_size":text.len(),
                "modified_at":range["message"]["system_reminders"][0]["payload"]["modified_at"].as_str().unwrap(),"next_range":"bytes=40-"}),
            "the producer declares the byte range and the continuation"
        );
        // Control: `a字🙂` is 1+3+4 bytes, so offset 1 is the start of 字 and
        // a page there is a legitimate read of complete characters.
        let (boundary, boundary_kinds) = shown(&request, "page-boundary");
        let boundary_row = row_of("page-boundary");
        assert_eq!(boundary_row["outcome"], "completed", "offset 1 is a character boundary: {boundary_row}");
        assert_eq!(boundary, text[1..9], "whole characters from the boundary");
        assert_eq!(boundary_row["message"]["system_reminders"][0]["payload"]["offset"], 1);
        assert_eq!(boundary_kinds, ["file_read_range"], "{boundary_kinds:?}");
        // [2, 5) cuts through both 字 and 🙂. The actual page is [1, 8).
        let middle_row = row_of("page-middle");
        assert_eq!(middle_row["outcome"], "completed");
        assert_eq!(middle_row["message"]["tool_name"], "Read");
        assert_eq!(middle_row["text_result_policy"], "source_bounded");
        assert_eq!(middle, "字🙂");
        assert_eq!(persisted_text(&middle_row), middle);
        assert_eq!(middle_kinds, ["file_read_range"]);
        let note = &middle_row["message"]["system_reminders"][0];
        assert_eq!(note["payload"], json!({"requested_offset":2,"target_end":5,
            "offset":1,"next_offset":8,"size":7,"eof":false,"file_size":text.len(),
            "modified_at":range["message"]["system_reminders"][0]["payload"]["modified_at"],"next_range":"bytes=8-"}));
        let reminder = note["content"].as_str().unwrap();
        assert!(reminder.contains("UTF-8") && reminder.contains("from 2 to 1") && reminder.contains("from 5 to 8"));
        assert!(reminder.ends_with("Continue with \"range\": \"bytes=8-\"."));
        assert!(request["input"].as_array().unwrap().iter().any(|part| part["call_id"] == "page-middle"
            && part["output"].as_str().is_some_and(|output| output.contains(reminder))));
        // Follow each producer-declared offset through EOF.
        let request = model_request(&fixture, 5).await;
        let (next, next_kinds) = shown(&request, "page-next");
        let next_row = row_of("page-next");
        assert_eq!(next_row["outcome"], "completed", "{next_row}");
        let next_payload = &next_row["message"]["system_reminders"][0]["payload"];
        assert_eq!(next_payload["offset"], 40, "the model continued at the producer's next_offset, not a guess");
        assert_eq!(next_payload["size"], next.len() as u64);
        assert_eq!(next_payload["next_offset"], 40 + next.len() as u64);
        assert_eq!(next_payload["eof"], false);
        assert_eq!(next_kinds, ["file_read_range"], "{next_kinds:?}");
        assert_eq!(next, text[40..40 + next.len()], "page two is the next stretch of the kept text");
        let (last, last_kinds) = shown(&request, "page-last");
        let last_row = row_of("page-last");
        assert_eq!(last_row["outcome"], "completed", "{last_row}");
        let last_payload = &last_row["message"]["system_reminders"][0]["payload"];
        assert_eq!(last_kinds, ["file_read_range"]);
        assert_eq!(last_payload, &json!({"offset":next_payload["next_offset"],
            "next_offset":text.len(),"size":last.len(),"eof":true,"file_size":text.len(),
            "modified_at":range["message"]["system_reminders"][0]["payload"]["modified_at"]}));
        assert_eq!([first, next, last].concat(), text);
        assert_eq!(fs::read_dir(data_root.join("tool-results")).unwrap().count(), 1, "reading the kept file copies nothing out");
        assert_eq!(fs::read(path).unwrap(), text.as_bytes(), "the kept file is unchanged by reading");
    } else {
        assert!(rows.iter().all(|row| row.data["call_id"] != "page-first"), "without a reference the model has nothing to page");
        assert!(!data_root.join("tool-results").exists(), "nothing is kept without a data root");
    }
    engine.stop().await;
}

// The limit is taken from this step's configuration: under the same "N%"
// setting the over-limit text is returned unchanged with a wide window and
// cut to a preview whose length is the window's percentage with a narrow
// one. (The 10% default is exercised by the limit-boundaries scenario.)
// @proves TL-19
// @scenario tool-result-offload-sources-and-reread@8e9c0b3adf96c920
#[tokio::test]
async fn a_percentage_limit_follows_the_configured_window() {
    // Each run gets its own fixture: the scripted model counts turns per
    // fixture, and both windows are far above the compaction trigger (80% of
    // the window), so the three tool steps are never pre-empted.
    // 1% of 400_000 tokens = 4_000 tokens = 16_000 characters: the 3_000-
    // character text fits and is returned unchanged.
    let wide = preview_under(400_000).await;
    // 1% of 60_000 tokens = 600 tokens = 2_400 characters: the text is cut.
    let narrow = preview_under(60_000).await;
    let text = plain_text(LIMIT_TOKENS * 3);
    assert_eq!(wide, text, "within the percentage limit the text is returned unchanged");
    assert_eq!(narrow, text.chars().take(2_400).collect::<String>(), "the preview is 1% of the narrow window, in characters");
}

/// Send the over-limit script once under the given model window and return the
/// text the model received for the `over` call.
async fn preview_under(window: u64) -> String {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let database = root.join("engine.db");
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    fs::write(root.join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(&root, &master).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"percent-run",
        "input":{"kind":"message","text":"Read three fixture reports."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":"1%"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{MODE}",fixture.origin),"max_retries":0,
                "context_window_tokens":window}],
            "permission":{"preset":"full_ask"},
            "devices":{"list":[]},
            "workspaces":{"list":[]},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{MODE}",fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"percent-run"}));
    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    let (text, _) = shown(&model_request(&fixture, 4).await, OVER);
    engine.stop().await;
    text
}

// TL-13 / TL-19: the built-in Read meets an image on a real Local Device.
// The image is recognised by extension, read whole regardless of the byte
// paging arguments, and admitted by the model's own capability: a
// multimodal model receives it as an attachment on the Device's media
// root, a text-only model receives a plain capability error and the Run
// goes on. This is the producer side; the projection of an attachment to
// the model is proved by the image-pipeline and image-read-policy
// scenarios on the same message shape.
// @proves TL-13
async fn read_image(variant: &str) -> (Vec<Fact>, Value, tempfile::TempDir, std::path::PathBuf) {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data_root = root.join("data");
    fs::create_dir(&data_root).unwrap();
    let png = STANDARD.decode(PNG).unwrap();
    let (name, image, mode) = match variant {
        // Past the Local Device's single-read limit (16 MiB) and under the
        // media limit (20 MiB): only a paged read brings it back whole.
        "large" => ("wide.png", large_image(17 * 1024 * 1024), EDGE_LARGE_IMAGE_MODE),
        _ => ("dot.png", png, EDGE_IMAGE_MODE),
    };
    fs::write(data_root.join(name), &image).unwrap();
    let database = root.join("engine.db");
    let (engine, _master) = engine_with_local_device(&root, &root.join("runtime-profile"), &database).await;
    let registered = engine.post("/v1/products", None, json!({"name":"Read image fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":mode})).await;
    let session = session["session_id"].as_str().unwrap();
    let input_types = match variant {
        "multimodal" | "large" => json!(["text/plain", "image/png"]),
        "text" => json!(["text/plain"]),
        other => panic!("unexpected image variant {other}"),
    };
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"image-run",
        "input":{"kind":"message","text":"Look at the dot."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{mode}",fixture.origin),
                "max_retries":0,"input_types":input_types,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            "devices":{"list":[{"id":"fixture-device","type":"local","root":data_root}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":data_root,"device":"fixture-device"}]},
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"image-run"}));
    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    let request = model_request(&fixture, 2).await;
    engine.stop().await;
    (rows, request, directory, data_root)
}

/// The 1x1 PNG the Local Device fixtures already use.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/WlkAAAAASUVORK5CYII=";

// A multimodal model's Read of an image returns the image as an attachment
// kept on the Device's media root, whole, whether or not byte paging
// arguments were given. The Run completes and the tool's outcome is its own.
// @proves TL-13
// @scenario read-paging-and-images@9693a311dc33449b
#[tokio::test]
async fn a_multimodal_read_of_an_image_returns_it_whole_as_an_attachment() {
    let (rows, request, _directory, data_root) = read_image("multimodal").await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    let png = STANDARD.decode(PNG).unwrap();
    for id in ["image-whole", "image-paged", "image-offset", "image-length"] {
        let row = &rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == id).unwrap().data;
        assert_eq!(row["outcome"], "completed", "{id}: {row}");
        let notes = row["message"]["attachments"].as_array().unwrap_or_else(|| panic!("{id}: the result carries an attachment: {row}"));
        assert_eq!(notes.len(), 1, "{id}: exactly one image, never a page: {row}");
        let attachment = &notes[0];
        assert_eq!(attachment["device_id"], "fixture-device", "{id}");
        assert_eq!(attachment["mime_type"], "image/png", "{id}");
        assert_eq!(attachment["size"], png.len() as u64, "{id}: the whole image, in bytes");
        assert_eq!(attachment["filename"], "dot.png", "{id}");
        assert!(row.get("text_result_policy").is_none(), "{id}: an image is not a source-bounded text page: {row}");
        assert!(row["message"]["system_reminders"].as_array().is_none_or(|notes| notes.is_empty()), "{id}: no text range reminder rides on an image: {row}");
        let path = std::path::PathBuf::from(attachment["path"].as_str().unwrap());
        assert_eq!(fs::read(&path).unwrap(), png, "{id}: the kept media file is the exact image bytes");
        let media = data_root.join("media");
        assert_eq!(path.parent().unwrap(), media, "{id}: kept under the Device data root's media/, outside the workspace files");
        assert!(!data_root.join("tool-results").exists(), "{id}: an image is never offloaded as text");
        let wire = request.to_string();
        assert!(!wire.contains("tool_result_offload"), "{id}: an image is never offloaded as text");
        assert!(wire.contains("data:image/png;base64,"), "{id}: the model receives the image itself");
        assert!(wire.contains(&format!("data:image/png;base64,{PNG}")), "{id}: the exact image bytes");
    }
    assert_eq!(fs::read_dir(data_root.join("media")).unwrap().count(), 1, "both calls keep the one image, content-addressed, no copy");
    let _ = request;
}

// A text-only model's Read of an image is a plain capability error: no
// attachment, nothing kept, the Run goes on to the next model turn.
// @proves TL-13
// @scenario read-paging-and-images@9693a311dc33449b
#[tokio::test]
async fn a_text_only_model_reading_an_image_gets_a_capability_error_and_the_run_goes_on() {
    let (rows, request, _directory, data_root) = read_image("text").await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed", "the failed call does not end the Run");
    for id in ["image-whole", "image-paged", "image-offset", "image-length"] {
        let row = &rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == id).unwrap().data;
        assert_eq!(row["outcome"], "failed", "{id}: {row}");
        assert!(row["message"]["attachments"].as_array().is_none_or(|a| a.is_empty()), "{id}: no attachment: {row}");
        let (text, _) = shown(&request, id);
        assert!(text.contains("does not support viewing images"), "{id}: the model is told why: {text}");
        assert!(text.contains("model_not_multimodal"), "{id}: the error is named: {text}");
    }
    assert!(!data_root.join("media").exists(), "nothing is kept for a model that cannot see it");
    let _ = request;
}

// A real write failure with a Device present: the space's Device exists and
// its data root is readable, but the data root is not in the Device's write
// scope, so the Device itself refuses the kept file. The model gets the
// preview and the failure reminder, no reference, nothing kept.
// @proves TL-19
// @scenario tool-result-offload-write-failures@e2594c7151005beb
#[tokio::test]
async fn a_device_that_refuses_the_write_keeps_the_preview_and_the_original_tool_outcome() {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let root = super::fixture_environment::fixture_root(directory.path());
    let data = root.join("data");
    fs::create_dir(&data).unwrap();
    let database = root.join("engine.db");
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    // The data root is readable (so the space and its Device resolve) but is
    // not a write root, so the Device denies writing under it.
    let elsewhere = root.join("writable-elsewhere");
    fs::create_dir(&elsewhere).unwrap();
    fs::write(root.join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"allow",
            "local_runtime":{"profile_dir":root.join("runtime-profile"),
                "device_executable":super::fixture_device_binary::device_binary(),"scope":{
                "operations":["file.stat","file.read","file.write"],
                "read_roots":[root],"write_roots":[elsewhere],"deny_roots":[],"allow_unsandboxed":true,
            }},
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(&root, &master).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"denied-write-request",
        "input":{"kind":"message","text":"Read three fixture reports."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"context":{"tool_result_limit":LIMIT_TOKENS}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":format!("{}/v1?{MODE}",fixture.origin),"max_retries":0,
                "context_window_tokens":1_000_000}],
            "permission":{"preset":"full_ask"},
            "devices":{"list":[{"id":"fixture-device","type":"local","root":data}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":data,"device":"fixture-device"}]},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{MODE}",fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"denied-write-request"}));

    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = settled(&db, session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    assert_eq!(fixture.captures.lock().unwrap().tool_params.len(), 3, "all three calls reach the MCP server");
    let final_request = model_request(&fixture, 4).await;
    let over_text = plain_text(LIMIT_TOKENS * 3);

    // The control holds: a result exactly at the limit is untouched.
    let (shown_exact, kinds) = shown(&final_request, EXACT);
    assert_eq!(shown_exact, plain_text(LIMIT_TOKENS));
    assert!(kinds.is_empty(), "{EXACT}: {kinds:?}");

    // The over-limit results: preview, failure reminder, no reference.
    for call in [OVER, UNSAVED] {
        let (shown_text, kinds) = shown(&final_request, call);
        assert_eq!(shown_text, over_text[..LIMIT_CHARS], "{call}: complete bounded preview");
        assert_eq!(kinds, ["tool_result_offload_failed"], "{call}: only a failure reminder: {kinds:?}");
        let row = ended(&rows, call);
        assert_eq!(persisted_text(row), shown_text, "{call}: the persisted text is what the model reads");
        assert_eq!(persisted_kinds(row, call), ["tool_result_offload_failed"], "{call}");
        assert_eq!(row["message"]["system_reminders"][0]["payload"], json!({}), "{call}: no device or path is claimed");
    }
    // Nothing was written under the data root, and nothing elsewhere either.
    assert!(!data.join("tool-results").exists(), "the refused write kept nothing under the data root");
    assert_eq!(fs::read_dir(&data).unwrap().count(), 0, "the data root stays empty");
    assert_eq!(fs::read_dir(&elsewhere).unwrap().count(), 0, "no fallback file is created elsewhere");
    engine.stop().await;
}

// A 17 MiB image on a real Local Device is brought back whole: it is past
// the Device's single-read limit (16 MiB) and under the media limit, so only
// a paged read can deliver it. The attachment carries the whole file's size
// and the kept media file is byte for byte the image.
// @proves TL-13
// @scenario read-paging-and-images@9693a311dc33449b
#[tokio::test]
async fn a_large_image_past_the_local_single_read_limit_is_read_whole_in_pages() {
    let (rows, _request, _directory, data_root) = read_image("large").await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    let image = large_image(17 * 1024 * 1024);
    assert!(image.len() as u64 > 16 * 1024 * 1024, "the fixture is past the Device's single-read limit");
    for id in ["image-whole", "image-paged"] {
        let row = &rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == id).unwrap().data;
        assert_eq!(row["outcome"], "completed", "{id}: {row}");
        let attachments = row["message"]["attachments"].as_array().unwrap();
        assert_eq!(attachments.len(), 1, "{id}: one attachment");
        assert_eq!(attachments[0]["size"], image.len() as u64, "{id}: the whole 17 MiB, in bytes");
        assert_eq!(attachments[0]["mime_type"], "image/png", "{id}");
        let path = std::path::PathBuf::from(attachments[0]["path"].as_str().unwrap());
        let kept = fs::read(&path).unwrap_or_else(|error| panic!("{id}: the kept media file: {error}"));
        assert_eq!(kept.len(), image.len(), "{id}: the kept file is complete, not cut at the read limit");
        assert_eq!(kept, image, "{id}: byte for byte the image");
    }
    assert_eq!(fs::read_dir(data_root.join("media")).unwrap().count(), 1, "both calls share one content-addressed file");
}

/// A synthetic image of `size` bytes: a PNG signature and IHDR so the
/// Engine can estimate tokens, then filler to the intended length.
fn large_image(size: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(size);
    bytes.extend_from_slice(&[
        0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 13, b'I', b'H', b'D', b'R',
        0, 0, 0, 64, 0, 0, 0, 64, 8, 6, 0, 0, 0, 0, 0, 0, 0,
    ]);
    bytes.resize(size, 0x5a);
    bytes
}

/// The n-th model request of this fixture, waited for by its arrival rather
/// than by a timer. Requests are recorded in arrival order.
async fn model_request(fixture: &Fixture, turn: usize) -> Value {
    timeout(LIMIT, async {
        loop {
            if let Some(request) = fixture.captures.lock().unwrap().models.get(turn - 1).cloned() {
                break request;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("model request {turn} did not arrive"))
}
