//! TL-10 / A-03 / A-08: a product tool that suspends may say how long it is
//! prepared to wait and what the model should be told when nobody answers in
//! time. The deadline is the engine's to keep; the sentence is the product's.
//! @proves A-03 A-05 A-08 TL-10
// @scenario wait-timeout-sentence@da01f35ff3eddf49
// @scenario question-answer-body@ae60c4bff8932b50

use super::*;

/// A deadline a few seconds out, plus the sentence the product wants spoken.
pub(super) const TIMEOUT_MODE: &str = "wait-timeout";
/// The same deadline and no sentence: the engine's own sentence.
pub(super) const NO_SENTENCE_MODE: &str = "wait-timeout-plain";
/// A sentence with no deadline behind it: nothing to describe, refused.
pub(super) const BAD_SENTENCE_MODE: &str = "wait-timeout-orphan";
const SENTENCE: &str = "用户在 10 分钟内没有回答，已超时结束。";

/// The block each mode suspends with. The deadline is an absolute Store-clock
/// time in epoch seconds; the fixture cannot read the engine's clock, so the
/// engine accepts any non-negative number and the test only needs one that is
/// already in the past by the time patrol looks.
pub(super) fn block_for(mode: Option<&str>) -> Option<Value> {
    let mut block = block();
    match mode {
        Some(TIMEOUT_MODE) => {
            block["deadline_at"] = json!(UNIX_EPOCH.elapsed().unwrap().as_secs_f64() + 2.0);
            block["timeout_result"] = json!(SENTENCE);
        }
        Some(NO_SENTENCE_MODE) => {
            block["deadline_at"] = json!(UNIX_EPOCH.elapsed().unwrap().as_secs_f64() + 2.0);
        }
        Some(BAD_SENTENCE_MODE) => {
            block["timeout_result"] = json!(SENTENCE);
        }
        _ => return None,
    }
    Some(block)
}

/// One engine run against the fixture in `mode`, driven to its durable terminal fact.
struct Finished {
    engine: EngineProcess,
    token: Zeroizing<String>,
    _directory: tempfile::TempDir,
    session: String,
    journal: Vec<Fact>,
}

/// Start an engine, register the product, open a session and submit one message
/// whose only tool source is the fixture in `mode`. Returns once the run has
/// reached its durable terminal fact, together with the journal. The engine is
/// kept alive so a test can still read the timeline after the fact.
async fn run_to_end(mode: &str) -> Finished {
    let fixture = Fixture::start().await;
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
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"fixture-request",
        "input":{"kind":"message","text":"Select a fixture value."},
        "config":{"agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{}/v1",fixture.origin),"max_retries":0}],
            "permission":{"preset":"full_auto"},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{mode}",fixture.origin),
                "headers":{"Authorization":seal(public_key, &fixture.credential)}}]},
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"fixture-request"}), "{mode}");
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    // Poll the durable fact, never a timer: the wait's deadline is a few seconds out
    // and patrol runs every second, so the margin is an order of magnitude.
    let journal = timeout(LIMIT, async {
        loop {
            let rows = journal(&db, &session);
            if rows.iter().any(|row| row.kind == "run.ended") { break rows; }
            sleep(Duration::from_millis(20)).await;
        }
    }).await.unwrap_or_else(|_| panic!("{mode} must reach a durable terminal result"));
    Finished { engine, token, _directory: directory, session, journal }
}

// @proves A-03 A-05 A-08 TL-10
// @scenario wait-timeout-sentence@da01f35ff3eddf49
#[tokio::test]
async fn a_product_wait_times_out_with_the_sentence_the_product_declared() {
    let Finished { engine, token, session, journal, .. } = run_to_end(TIMEOUT_MODE).await;

    // The wait parked with the product's deadline on its start row, and the sentence beside it.
    let wait = once(&journal, "wait.started");
    assert_eq!(wait.data["awaiting"], "external_result");
    let deadline = wait.data["deadline"].as_f64().expect("the product's deadline is recorded");
    assert!(deadline > 0.0);
    assert_eq!(wait.data["block"]["kind"], "fixture_selection");
    assert_eq!(wait.data["block"]["payload"], block()["payload"]);
    assert_eq!(wait.data["block"]["timeout_result"], SENTENCE);

    // Patrol closed it as a timeout, and only then did the call fail.
    let ended = once(&journal, "wait.ended");
    assert_eq!(ended.data["outcome"], "timed_out");
    assert!(ended.seq > wait.seq);
    let tool = once(&journal, "tool.ended");
    assert_eq!(tool.data["outcome"], "failed");
    assert!(tool.seq > ended.seq);
    assert_eq!(tool.data["message"]["content"], SENTENCE, "A-08: the body is the product's sentence, not the engine's");

    // The model read that result and finished the run; the engine opened no second wait.
    assert_eq!(once(&journal, "run.ended").data["outcome"], "completed");
    assert_eq!(journal.iter().filter(|row| row.kind == "wait.started").count(), 1);
    assert_eq!(journal.iter().filter(|row| row.kind == "wait.ended").count(), 1);

    // Nothing is left for the product to answer.
    let opening = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session,"agent_id":"m"})).await;
    assert_eq!(opening["snapshot"]["pending_blocks"], json!([]), "A-05: a timed-out wait leaves the pending view");
}

// @proves A-08 TL-10
// @scenario wait-timeout-sentence@da01f35ff3eddf49
#[tokio::test]
async fn a_product_wait_with_no_declared_sentence_times_out_with_the_engine_sentence() {
    let Finished { journal, .. } = run_to_end(NO_SENTENCE_MODE).await;
    assert_eq!(once(&journal, "wait.ended").data["outcome"], "timed_out");
    let tool = once(&journal, "tool.ended");
    assert_eq!(tool.data["outcome"], "failed");
    assert_eq!(tool.data["message"]["content"], "The wait timed out.");
    assert!(once(&journal, "wait.started").data["block"].get("timeout_result").is_none());
}

// @proves TL-10
// @scenario question-answer-body@ae60c4bff8932b50
// @scenario wait-timeout-sentence@da01f35ff3eddf49
#[tokio::test]
async fn a_timeout_sentence_with_no_deadline_is_refused_before_anything_is_suspended() {
    let Finished { journal, .. } = run_to_end(BAD_SENTENCE_MODE).await;
    assert!(!journal.iter().any(|row| row.kind == "wait.started"), "TL-10: no deadline, no suspension");
    let tool = once(&journal, "tool.ended");
    assert_eq!(tool.data["outcome"], "failed");
    assert_eq!(tool.data["message"]["content"], "mcp_invalid_result");
    assert_eq!(once(&journal, "run.ended").data["outcome"], "completed");
}
