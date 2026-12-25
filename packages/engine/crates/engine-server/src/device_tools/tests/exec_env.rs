//! The device script environment (CF-28): what the Engine hands the Device when an Agent
//! starts a command on a device whose effective config declares `exec.env`.
//!
//! Two layers, both against the loopback HTTP `Fixture` in `tests.rs`:
//!
//! - `prepare` alone: which tables are refused before anything is dispatched, and that a
//!   refusal never carries a variable value;
//! - a real Run (store + scripted model + `advance`): the exact `exec` params the Device
//!   receives — the whole table, sealed values opened only for that request, no `env` key at
//!   all when nothing is declared — and that no durable fact or model request ever contains
//!   a value.

use super::*;

/// The one command the loopback fixture accepts for `exec` (it asserts the exact text).
const COMMAND: &str = "printf remote-marker > dispatched.txt";
/// A sealed script variable. Its kid (`env`) differs from the fixture device token's
/// (`test`), so the recording opener below can tell the two apart.
fn sealed() -> Value {
    json!({"$secret": {"kid": "env"}})
}

/// What the recording opener returns for a sealed script variable.
const OPENED: &str = "opened-script-variable";
const TOKEN: &str = "fixture-only-device-token";

/// Opens exactly two sealed kinds: the fixture Device token and the script variable.
/// Every opening is recorded so a test can assert what was opened, not just how often.
#[derive(Default)]
struct Recording(Mutex<Vec<&'static str>>);
impl OpenCredential for Recording {
    fn open(&self, sealed: &Value) -> Option<Zeroizing<String>> {
        let opened = match sealed["$secret"]["kid"].as_str()? {
            "test" => TOKEN,
            "env" => OPENED,
            other => panic!("no fixture seals a value under kid {other}"),
        };
        self.0.lock().unwrap().push(opened);
        Some(Zeroizing::new(opened.into()))
    }
}

fn bash_call(id: &str, command: &str) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "Bash".into(),
        side_effect: true,
        ..ToolCall::default()
    };
    call.arguments.insert("command".into(), Arg::String(command.into()));
    call
}

/// `full_access`: the plan carries no sandbox policy, so the only thing under test is `env`.
fn preset(fixture: &Fixture) -> EffectiveConfig {
    let mut config = fixture.config(&["Bash"]);
    let mut raw = json!({"permission": {"preset": "full_access"}});
    super::super::normalize::normalize_main_permission(&mut raw).unwrap();
    Arc::make_mut(&mut config.value).insert("permission".into(), raw["permission"].clone());
    config
}

/// The same session, with `exec` set on the one declared device. `None` leaves the device
/// without an `exec` member at all.
fn with_exec(mut config: EffectiveConfig, exec: Option<Value>) -> EffectiveConfig {
    let devices = Arc::make_mut(&mut config.value);
    let device = devices
        .get_mut("devices")
        .and_then(|devices| devices.get_mut("list"))
        .and_then(Value::as_array_mut)
        .and_then(|list| list.first_mut())
        .expect("the fixture declares one device");
    match exec {
        Some(exec) => device["exec"] = exec,
        None => {
            device.as_object_mut().expect("a device object").remove("exec");
        }
    }
    config
}

async fn authorize(bound: &BoundDeviceTools<'_>, config: &EffectiveConfig, call: &ToolCall) -> ToolAuthorization {
    bound.prepare(config, call).await.unwrap()
}

/// Nothing that needs the Device's authority reached it: no capability read, no stat, no
/// exec. (The anonymous identity discovery a binding may do before it holds a token is
/// not an operation and is not counted.)
fn nothing_reached_the_device(fixture: &Fixture) -> bool {
    fixture.operations().iter().all(|operation| operation == "identity")
        && fixture.exec_params.lock().unwrap().is_empty()
}

fn denial(label: &str, authorization: &ToolAuthorization) -> (Map<String, Value>, String) {
    match authorization {
        ToolAuthorization::Deny { basis, reason } => (basis.clone(), reason.clone()),
        ToolAuthorization::Allow { basis } => panic!("{label}: expected a denial, got an allow: {basis:?}"),
        ToolAuthorization::InvalidParams { reason } => panic!("{label}: expected a denial, got invalid params: {reason}"),
        _ => panic!("{label}: expected a denial, got an approval or a delivery"),
    }
}

// @proves CF-29
#[test]
fn output_matcher_is_reused_for_one_run_config_and_rotates_on_replacement() {
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Recording::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let mut config = EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: Arc::new(Map::from_iter([("devices".into(), json!({"list": [{"exec": {"env": {"TOKEN": sealed()}}}]}))])),
    };
    assert_eq!(bound.output_redactor(&config).text(OPENED), "[redacted]");
    assert_eq!(bound.output_redactor(&config.clone()).text(OPENED), "[redacted]");
    assert_eq!(opener.0.lock().unwrap().len(), 1, "one opening per effective version");
    config.source_seq = NonZeroU64::new(2).unwrap();
    config.value = Arc::default();
    assert!(bound.output_redactor(&config).is_empty());
    assert!(bound.output_redactor(&config).is_empty());
    assert_eq!(opener.0.lock().unwrap().len(), 1);
}

// @scenario device-exec-environment@b99c08038e7416db
#[tokio::test]
async fn an_invalid_script_environment_is_refused_before_dispatch_without_echoing_any_value() {
    // 经过 5 / 应该看到 5: each illegal table is refused by `prepare` — before anything
    // reaches the Device — and the refusal names the field, never a value. The value that
    // must not be echoed is unique per case so a leak in any path is attributed.
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let secret = "do-not-echo-script-value";
    let cases: Vec<(&str, Value)> = vec![
        ("empty name", json!({"": secret})),
        ("name with =", json!({"BAD=NAME": secret})),
        ("NUL in name", json!({"BAD\u{0}NAME": secret})),
        ("NUL in value", json!({"FINE": format!("{secret}\u{0}")})),
        ("reserved $enc", json!({"$enc": secret})),
        ("reserved $secret", json!({"$secret": secret})),
        ("not an object", json!([secret])),
        ("value is not a string", json!({"FINE": {"nested": secret}})),
        ("value is null", json!({"FINE": null})),
    ];
    for (label, env) in cases {
        let config = with_exec(preset(&fixture), Some(json!({"env": env})));
        let (basis, reason) = denial(label, &authorize(&bound, &config, &bash_call("bad-env", COMMAND)).await);
        assert_eq!(basis["source"], "tool_config", "{label}: {basis:?}");
        assert!(!format!("{basis:?} {reason}").contains(secret), "{label}: the refusal echoed a value");
        assert!(nothing_reached_the_device(&fixture), "{label}: nothing reaches the Device: {:?}", fixture.operations());
    }
    // CF-28: whether two names are one variable is the target Device's own fact. The
    // loopback Device declares a POSIX system, so `Path` and `PATH` are two variables and
    // the call is planned. (No Bash reaches a Windows Device in this Engine: a Windows
    // remote binding is refused as DEVICE_UNSUPPORTED before any table is read, so the
    // Windows half of the rule is pinned on the reader itself, just below.)
    let colliding = json!({"Path": secret, "PATH": format!("other-{secret}")});
    let posix = with_exec(preset(&fixture), Some(json!({"env": colliding})));
    assert!(matches!(authorize(&bound, &posix, &bash_call("posix-collision", COMMAND)).await, ToolAuthorization::Allow { .. }),
        "on a POSIX device `Path` and `PATH` are two variables");
    assert_eq!(fixture.exec_params.lock().unwrap().len(), 0, "prepare plans, it does not dispatch");
}

/// The platform half of CF-28, on the reader: the table decides nothing on its own; the
/// Device's declared operating system does, and a collision refuses the whole table
/// rather than dropping one of the two names.
// @proves CF-28
#[test]
fn two_names_that_differ_only_by_case_are_one_variable_only_on_a_windows_device() {
    use super::super::bash::ScriptEnvironment;
    struct Never;
    impl OpenCredential for Never {
        fn open(&self, _: &Value) -> Option<Zeroizing<String>> {
            panic!("no sealed value is declared")
        }
    }
    // `Failure` carries no Debug on purpose (its text is a static string, never a
    // value), so the verdicts are read as booleans instead of `unwrap`.
    fn read(devices: Value) -> Result<ScriptEnvironment, ()> {
        let config = EffectiveConfig {
            source_seq: NonZeroU64::new(1).unwrap(),
            value: Arc::new(json!({"devices": devices}).as_object().unwrap().clone()),
        };
        ScriptEnvironment::read(&config, "d", &Never).map_err(|_| ())
    }
    fn admitted(table: &ScriptEnvironment, windows: bool) -> bool {
        table.admit_platform(windows).is_ok()
    }

    // POSIX: `Path` and `PATH` are two variables, and the table is sent whole.
    let table = read(json!({"list": [{"id": "d", "exec": {"env": {
        "Path": "one", "PATH": "two", "Plain": "x",
    }}}]})).ok().expect("a table of distinct names is read");
    assert!(admitted(&table, false));
    assert_eq!(table.to_value(), json!({"PATH": "two", "Path": "one", "Plain": "x"}));
    // Windows: `Path`/`PATH` are one variable, so the whole table is refused — `Plain`
    // is not silently sent on its own.
    assert!(!admitted(&table, true));
    // The same rule for names that are not environment names anyone relies on.
    let table = read(json!({"list": [{"id": "d", "exec": {"env": {
        "Plain": "x", "PLAIN": "y",
    }}}]})).ok().expect("read on its own; the platform decides");
    assert!(admitted(&table, false));
    assert!(!admitted(&table, true));
    // Two identical names in one JSON object cannot happen (serde_json keeps the last),
    // and the table is still a table: no false collision on a single name.
    let table = read(json!({"list": [{"id": "d", "exec": {"env": {"Same": "x", "Other": "y"}}}]}))
        .ok().expect("two unrelated names are read");
    assert!(admitted(&table, true) && admitted(&table, false));

    // An absent table is not a table: nothing to admit, nothing to send.
    for devices in [
        json!({"list": [{"id": "d"}]}),
        json!({"list": [{"id": "d", "exec": {"env": {}}}]}),
        json!({"list": [{"id": "d", "exec": null}]}),
        json!({"list": [{"id": "d", "exec": {"env": null}}]}),
        json!({"list": [{"id": "other", "exec": {"env": {"A": "x"}}}]}),
        json!({}),
    ] {
        let table = read(devices.clone()).ok().unwrap_or_else(|| panic!("no table is declared in {devices}"));
        assert!(table.is_empty(), "{devices}");
        assert!(admitted(&table, true) && admitted(&table, false), "{devices}");
    }
    // A member of `exec` other than `env`, or an `env` that is not an object, is a
    // broken configuration and is refused rather than read as "no table".
    for devices in [
        json!({"list": [{"id": "d", "exec": {"other": {}}}]}),
        json!({"list": [{"id": "d", "exec": {"env": []}}]}),
        json!({"list": [{"id": "d", "exec": "env"}]}),
        json!({"list": [{"id": "d", "exec": []}]}),
    ] {
        assert!(read(devices.clone()).is_err(), "refused: {devices}");
    }
}

// @scenario device-exec-environment@b99c08038e7416db
#[tokio::test]
async fn a_sealed_value_that_cannot_be_opened_refuses_the_command_instead_of_dropping_the_variable() {
    // 应该看到 5: a sealed value the deployment cannot open refuses the command; the
    // Engine never starts the process with the variable silently missing.
    // The Device token opens (the Device itself is reachable); only the script variable
    // cannot be. The command must still be refused: starting it without the variable
    // would run a script against the wrong environment and report success.
    struct UnopenableVariable;
    impl OpenCredential for UnopenableVariable {
        fn open(&self, sealed: &Value) -> Option<Zeroizing<String>> {
            (sealed["$secret"]["kid"] == "test").then(|| Zeroizing::new(TOKEN.into()))
        }
    }
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let tools = DeviceTools::new().unwrap();
    let authority = Authority::current();
    let bound = tools.bind_device_run("product", "session", "agent", &UnopenableVariable, &authority);
    bound.agent_role().set(true).unwrap();
    let config = with_exec(
        preset(&fixture),
        Some(json!({"env": {"PLAIN": "kept", "TOKEN": sealed()}})),
    );
    let (basis, reason) = denial("unopenable sealed value", &bound.prepare(&config, &bash_call("unopenable", COMMAND)).await.unwrap());
    assert_eq!(basis["source"], "tool_config", "{basis:?}");
    assert!(!format!("{basis:?} {reason}").contains("kept"), "the refusal echoed a literal value");
    // Refused from configuration alone: the Device is neither connected nor asked anything.
    assert!(nothing_reached_the_device(&fixture), "{:?}", fixture.operations());
}

// @scenario device-exec-environment@b99c08038e7416db
#[tokio::test]
async fn the_device_receives_the_whole_table_and_nothing_else_ever_does() {
    // 经过 1–4 / 应该看到 1–3, end to end through a real Run.
    use anywhere_engine_runtime::{
        execution::{AdvanceOutcome, AdvanceTarget, ResponsesRunModel, Terminal, advance},
        model_http::ResponsesClient,
        model_port::ModelPolicy,
    };
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, NewSession, PreparedUserMessage,
            ProductSource, SessionAdmission, ScheduledAdmissionStore,
            observe::ObserveStore,
        },
    };

    struct DispatchAuthority;
    impl DeviceAuthority for DispatchAuthority {
        fn authorize<'a>(&'a self, _: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
            Box::pin(std::future::ready(Some(DevicePrincipal {
                product_id: "product".into(),
                product_auth_version: 7,
                product_key_version: 3,
            })))
        }
        fn authorize_dispatch<'a>(
            &'a self,
            config: &'a EffectiveConfig,
            _: &'a anywhere_engine_store::store::LeaseToken,
        ) -> PortFuture<'a, Option<DevicePrincipal>> {
            self.authorize(config)
        }
    }
    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "product",
        product_auth_version: 7,
        product_key_version: 3,
        expires_at: f64::MAX,
    };
    const LITERAL: &str = "a b'\"$literal";
    const OTHER: &str = "other-session-value";
    const HIDDEN: &str = "plain-hidden-name";

    let data = tempfile::tempdir().unwrap();
    let db_path = data.path().join("fixture.db");
    let store = SqliteProvider::open(&db_path, NonZeroU16::MIN).await.unwrap();
    rusqlite::Connection::open(&db_path).unwrap().execute(
        "INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
         VALUES ('product', 'fixture', 'fixture-public-key', '2030-01-01T00:00:00Z', 7, 3)", [],
    ).unwrap();
    let SessionAdmission::Created(session) = store.create_session_current(
        NewSession {
            product: PRODUCT, request_id: "env-wire-session", main_agent_id: "agent", metadata: None,
        },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("new session required") };
    let device = Fixture::start_for_session(WriteReply::Known, &session, "/bin/sh", "seatbelt").await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen = requests.clone();
    let serving = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let seen = seen.clone();
            let _ = http1::Builder::new().keep_alive(false).serve_connection(
                TokioIo::new(socket), service_fn(move |request: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let bytes = request.into_body().collect().await?.to_bytes();
                        let mut requests = seen.lock().unwrap();
                        requests.push(serde_json::from_slice(&bytes).unwrap());
                        // One Bash call per Run: each of the three Runs is the model's
                        // first request of that Run, i.e. every odd request overall.
                        let event = if requests.len() % 2 == 1 {
                            json!({"type":"response.output_item.done","output_index":0,"item":{
                                "type":"function_call","call_id":format!("env-wire-{}", (requests.len() + 1) / 2),
                                "name":"Bash","arguments":json!({"command":COMMAND}).to_string()
                            }})
                        } else {
                            json!({"type":"response.output_text.delta","delta":"done"})
                        };
                        let stream = format!("event: {}\ndata: {event}\n\nevent: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\"}}}}\n\n", event["type"].as_str().unwrap());
                        Ok::<_, hyper::Error>(Response::builder().header("content-type", "text/event-stream")
                            .body(Full::new(Bytes::from(stream))).unwrap())
                    }
                }),
            ).await;
        }
    });
    // Three rounds on the same session, each a full config (CF-01): first with the table,
    // then a full config without it, then with another table. What the Device receives per
    // round is the whole story.
    let opener = Recording::default();
    let mut model_config = preset(&device);
    Arc::make_mut(&mut model_config.value).insert("model".into(), json!({
        "name":"fixture-model", "provider":"openai-responses", "base_url":model_url, "max_retries":0,
    }));
    let first = with_exec(model_config.clone(), Some(json!({"env": {
        "AW_EXEC_TEST": LITERAL, "AW_EMPTY": "", "AW_HIDDEN": HIDDEN, "AW_TOKEN": sealed(),
    }})));
    store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "agent", request_id: "env-wire-message",
        body: "Run the fixture command", title: None, config: &pending_config(&first.value), metadata: None,
    }).await.unwrap();
    let tools = DeviceTools::new().unwrap();
    let bound = tools.bind_opener("product", &session, "agent", &opener, &DispatchAuthority);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let model = ResponsesRunModel::new(&policy, "product", None, |config: &EffectiveConfig| {
        bound.declarations(config)
    }).with_agent_role(bound.agent_role());
    let run = |run: &'static str| async {
        tokio::time::timeout(std::time::Duration::from_secs(15), advance(
            &store,
            AdvanceTarget { product_id: PRODUCT.product_id, session_id: &session, agent_id: "agent", proposed_run_id: run, holder: "fixture-node" },
            &model, &bound, std::future::pending(),
        )).await
    };
    let finished = |result: Result<Result<AdvanceOutcome, _>, _>, label: &str| {
        let outcome = result.unwrap_or_else(|_| panic!("{label}: the run did not finish in time")).unwrap();
        assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }), "{label}: {outcome:?}");
    };
    finished(run("env-wire-run").await, "round 1 (table)");

    // 经过 4: the next full config declares no script environment.
    let second = with_exec(model_config.clone(), None);
    store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "agent", request_id: "env-none-message",
        body: "Run the fixture command again", title: None, config: &pending_config(&second.value), metadata: None,
    }).await.unwrap();
    finished(run("env-none-run").await, "round 2 (no table)");

    // 经过 3: another table on the same device and session.
    let third = with_exec(model_config.clone(), Some(json!({"env": {"AW_EXEC_TEST": OTHER}})));
    store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "agent", request_id: "env-other-message",
        body: "Run the fixture command a third time", title: None, config: &pending_config(&third.value), metadata: None,
    }).await.unwrap();
    finished(run("env-other-run").await, "round 3 (other table)");
    serving.abort();

    // 应该看到 1: the Device received the whole table, literally; the sealed value was
    // opened for exactly that request and nothing was opened for the rounds without one.
    let received = device.exec_params.lock().unwrap().clone();
    assert_eq!(received.len(), 3, "one exec per round");
    assert_eq!(received[0]["env"], json!({
        "AW_EXEC_TEST": LITERAL, "AW_EMPTY": "", "AW_HIDDEN": HIDDEN, "AW_TOKEN": OPENED,
    }));
    // 应该看到 1–2: the sealed variable is opened for the exec that carried it, and once more
    // per effective config version by the CF-29 output-redaction boundary (which must open the
    // declared value to mask it). The rounds without a sealed variable open none, and nothing
    // opens it for the approval, the journal or the model. With the run-scoped redactor cache
    // that is one exec opening + one redaction opening for the single config that declares it.
    let opened = opener.0.lock().unwrap().clone();
    assert_eq!(opened.iter().filter(|kind| **kind == OPENED).count(), 2, "opened: {opened:?}");
    assert!(opened.iter().any(|kind| *kind == TOKEN), "the Device token is still opened per connection: {opened:?}");
    // 经过 4 / 应该看到 3: a full config without the table sends no `env` key at all —
    // not an empty table the Device would have to tell apart.
    assert!(received[1].get("env").is_none(), "a config without a script environment sends no env: {}", received[1]);
    assert_eq!(received[2]["env"], json!({"AW_EXEC_TEST": OTHER}));
    // 应该看到 3: a later session on the same Device never sees an earlier table.
    assert_ne!(received[0]["env"], received[2]["env"]);
    assert_eq!(device.exec_policy.lock().unwrap().as_ref(), Some(&json!({"apply_sandbox": false, "outside_sandbox": false})),
        "the script environment does not change the sandbox policy");

    // 应该看到 2, the durable side. Two different promises, kept apart on purpose:
    //
    // - a *sealed* value is never plaintext anywhere durable (CF-07, CF-17): not in any
    //   row, whatever its kind — not even in `input.received`, which holds the config;
    // - a *literal* value is ordinary configuration, recorded as the product declared it
    //   in `input.received` (CF-02). What the Engine adds on its own — the dispatch fact,
    //   the tool result — must carry no variable at all, sealed or literal, neither name
    //   nor value.
    let db = rusqlite::Connection::open_with_flags(&db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut statement = db.prepare("SELECT type, content FROM journal WHERE session_id = ?1 ORDER BY seq").unwrap();
    let rows: Vec<(String, String)> = statement
        .query_map([&session], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(rows.iter().filter(|(kind, _)| kind == "tool.dispatched").count(), 3, "one dispatch fact per round");
    let names = ["AW_EXEC_TEST", "AW_EMPTY", "AW_HIDDEN", "AW_TOKEN"];
    let everything: Vec<&str> = [LITERAL, OTHER, HIDDEN, OPENED].into_iter().chain(names).collect();
    let mut declared_configs = 0;
    for (kind, content) in &rows {
        // The sealed variable's plaintext: nowhere, in any row.
        assert!(!content.contains(OPENED), "journal `{kind}` carries the sealed value in plaintext: {content}");
        if kind == "input.received" {
            // The product's own declaration, exactly as declared: literals in plaintext,
            // the sealed variable still sealed.
            declared_configs += 1;
            continue;
        }
        for value in &everything {
            assert!(!content.contains(value), "journal `{kind}` carries `{value}`: {content}");
        }
    }
    // The first declared config: literals as written, the sealed variable still sealed.
    // Read the row as what it is — JSON — and compare the table as a structure.
    let declared = rows.iter()
        .find(|(kind, content)| kind == "input.received" && content.contains(HIDDEN))
        .map(|(_, content)| serde_json::from_str::<Value>(content).expect("a journal row is JSON"))
        .expect("the first input.received records the declared table");
    assert_eq!(declared["config"]["devices"]["list"][0]["exec"]["env"]["AW_EXEC_TEST"], json!(LITERAL));
    assert_eq!(declared["config"]["devices"]["list"][0]["exec"]["env"]["AW_HIDDEN"], json!(HIDDEN));
    assert_eq!(declared["config"]["devices"]["list"][0]["exec"]["env"]["AW_EMPTY"], json!(""));
    assert_eq!(declared["config"]["devices"]["list"][0]["exec"]["env"]["AW_TOKEN"]["$secret"]["kid"], json!("env"),
        "the sealed variable is recorded still sealed");
    // CF-21: a full config after the first is recorded as a delta on the current effective
    // config, so the later rounds add `input.received` rows that carry the change, not the
    // whole table again. What matters here is per row and already asserted above; this only
    // pins that every round really was read in (CF-03).
    assert!(declared_configs >= 3, "each round records its own input: {declared_configs}");
    let kinds: Vec<&str> = rows.iter().map(|(kind, _)| kind.as_str()).collect();
    assert!(kinds.iter().filter(|kind| **kind == "run.ended").count() >= 3, "three runs ended: {kinds:?}");

    // 应该看到 2, the model side: neither name nor value, sealed or literal, reaches the
    // model — not through the tool result and not through the environment notice (CF-19).
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 6, "two model requests per round");
    for request in requests.iter() {
        let text = request.to_string();
        for value in &everything {
            assert!(!text.contains(value), "a model request carries `{value}`");
        }
    }
    // The absence above is not an absent notice: the baseline environment notice really
    // reached the model, and it names the workspace — never a variable.
    let first = requests[0]["input"].as_array().unwrap();
    let notice = first.iter().find(|item| item.to_string().contains("Current Workspace"))
        .expect("the baseline environment notice reaches the model");
    assert!(notice.to_string().contains("selected"), "the notice names the workspace: {notice}");

    // 应该看到 2, the public read face. The session timeline carries the input and the
    // tool card; here it publishes neither the declared config nor any `env` member, so no
    // variable leaves through it — not the sealed one and not the literal ones the
    // recorded config does carry.
    let timeline = store.session_timeline(PRODUCT, &session, 50, None).await.unwrap();
    let public: Vec<Value> = timeline.items.into_iter().map(|entry| entry.into_session_item()).collect();
    let public = json!(public).to_string();
    assert!(public.contains("Run Command"), "the timeline really carries the tool card: {public}");
    assert!(public.contains("remote-marker"), "with the Device's real result, so the absence below is a real one: {public}");
    assert!(!public.contains("\"env\""), "the public timeline carries an env member: {public}");
    for value in &everything {
        assert!(!public.contains(value), "the public timeline carries `{value}`: {public}");
    }
}

use pending_fixture_config::pending_config;

#[path = "../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
