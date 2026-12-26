//! Policy production for the Bash command tool, checked against an isolated protocol fixture.
//!
//! These tests drive `prepare` against the HTTP `Fixture` in `tests.rs` (real identity,
//! capabilities, admission clock and receipt validation over loopback) and assert the exact
//! `exec.params.policy` the Engine hands the Device. They cover PM-23 and DV-09..12:
//!
//! - the three states follow **the policy actually sent**, never the Device's own sandbox claim;
//! - an ordinary unbounded command and an authorized escape both send the no-policy shape;
//! - a bounded command sends the full policy and the Device decides;
//! - Shell capability is judged on its own facts, never from `sandbox`.

use super::*;
use anywhere_engine_store::store::ApprovalReviewer;

/// The one command the loopback fixture in `tests.rs` accepts for `exec` (it asserts the exact text).
const COMMAND: &str = "printf remote-marker > dispatched.txt";

/// The no-policy wire shape (PM-23: an unbounded command, or an escape the authorization released).
fn no_policy() -> Value {
    json!({"apply_sandbox": false, "outside_sandbox": false})
}

// Local copies of the three small helpers `inventory.rs` keeps private, so that file (and its
// scenario bindings) is not touched for this module's sake.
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

fn shell_preset(fixture: &Fixture, preset: &str) -> EffectiveConfig {
    let mut config = fixture.config(&["Bash"]);
    let mut raw = json!({"permission":{"preset":preset}});
    super::super::normalize::normalize_main_permission(&mut raw).unwrap();
    Arc::make_mut(&mut config.value).insert("permission".into(), raw["permission"].clone());
    config
}

fn denial(authorization: &ToolAuthorization) -> (Map<String, Value>, String) {
    match authorization {
        ToolAuthorization::Deny { basis, reason } => (basis.clone(), reason.clone()),
        ToolAuthorization::Allow { .. } => panic!("expected a denial, got an allow"),
        ToolAuthorization::InvalidParams { reason } => panic!("expected a denial, got invalid params: {reason}"),
        _ => panic!("expected a denial"),
    }
}

fn escape_call(id: &str, command: &str, reason: &str) -> ToolCall {
    let mut call = bash_call(id, command);
    call.arguments
        .insert("sandbox_escape_reason".into(), Arg::String(reason.into()));
    call
}

/// A bounded permission whose path rules are **non-empty**: `{workspace}` only is writable, and
/// `{workspace}/hidden` is denied for both read and write. Used to prove that an authorized
/// escape sends no path lists while the session really did declare some.
fn bounded_with_denies(fixture: &Fixture, presence: &str, attitude: &str, rules: Value) -> EffectiveConfig {
    let mut config = fixture.config(&["Bash"]);
    let mut raw = json!({"permission":{
        "presence": presence, "attitude": attitude, "description": "escape policy fixture",
        "paths":{"write":{"allow":["{workspace}"],"deny":["{workspace}/hidden"]},"read":{"deny":["{workspace}/private"]}},
        "rules": rules,
    }});
    super::super::normalize::normalize_main_permission(&mut raw).unwrap();
    Arc::make_mut(&mut config.value).insert("permission".into(), raw["permission"].clone());
    config
}

async fn authorize(bound: &BoundDeviceTools<'_>, config: &EffectiveConfig, call: &ToolCall) -> ToolAuthorization {
    bound.prepare(config, call).await.unwrap()
}

// @scenario windows-sandbox-policy@5aa011810180c2d4
#[tokio::test]
async fn windows_command_policy_uses_verified_facts_and_frozen_approvals() {
    let fixture = Fixture::start_for_os(
        WriteReply::Known, "session", "C:/Windows/PowerShell.exe", "windows-acl-write", "windows",
    ).await;
    let features = json!({"read_deny":false,"write_deny":false,"multiple_write_roots":true,"enforcement":"partial"});
    *fixture.sandbox_claim.lock().unwrap() = ("windows-acl-write", Some(features.clone()));
    let mut config = fixture.config(&["Bash", "Read"]);
    let value = Arc::make_mut(&mut config.value);
    value["devices"]["list"][0]["root"] = json!("C:/device-root");
    value["workspaces"]["list"] = json!([
        {"id":"selected", "device":"ref", "path":"C:/workspace"},
        {"id":"other", "device":"ref", "path":"C:/workspace/other"},
    ]);
    value["permission"] = json!({
        "presence":"attended", "attitude":"cautious", "description":"Windows policy fixture",
        "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":["C:/workspace/private","{home}/.ssh"]}},
    });
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let call = bash_call("bounded-windows", "Write-Output fixture");
    let ToolAuthorization::Allow { basis } = authorize(&bound, &config, &call).await else {
        panic!("a verified Windows Device accepts a bounded write plan")
    };
    assert_eq!(basis["sandbox_features"], features);
    let policy = |id: &str| bound.bash_prepared.lock().unwrap().get(id).unwrap().policy();
    let bounded = policy(&call.id);
    assert_eq!(bounded, json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{
        "writable":["c:/workspace","c:/workspace/other"],"write_denied":[],"read_denied":[],
    }}));

    let mut read_config = config.clone();
    Arc::make_mut(&mut read_config.value)["permission"]["paths"]["read"]["deny"] = json!(["C:/workspace/private"]);
    let read = super::call("denied-file-read", "Read", Some("private/marker.txt"));
    let (basis, _) = denial(&authorize(&bound, &read_config, &read).await);
    assert_eq!(basis["source"], "path");

    let requested_escape = escape_call("ask-windows-escape", "Write-Output fixture", "Outside scope requested");
    let ToolAuthorization::Ask { action, reviewer: ApprovalReviewer::User, .. } =
        authorize(&bound, &config, &requested_escape).await else { panic!("a cautious escape must ask a human") };
    assert!(action.bash_execution.unwrap().sandbox_paths.is_none());

    let mut broad = config.clone();
    Arc::make_mut(&mut broad.value)["permission"]["paths"]["write"]["allow"] = json!(["*"]);
    let call = bash_call("broad-windows", "Write-Output fixture");
    assert!(matches!(authorize(&bound, &broad, &call).await, ToolAuthorization::Allow { .. }));
    assert_eq!(policy(&call.id), no_policy());

    let mut write_deny = config.clone();
    let permission = &mut Arc::make_mut(&mut write_deny.value)["permission"];
    permission["paths"]["write"]["deny"] = json!(["C:/workspace/private"]);
    permission["rules"] = json!([{"tools":"Bash","decision":"allow"}]);
    let call = bash_call("windows-with-write-exclusion", "Write-Output fixture");
    assert!(matches!(authorize(&bound, &write_deny, &call).await, ToolAuthorization::Allow { .. }));
    assert_eq!(policy(&call.id)["sandbox_paths"]["write_denied"], json!(["c:/workspace/private"]));
    let escape = escape_call("windows-authorized-escape", "Write-Output fixture", "Outside scope requested");
    assert!(matches!(authorize(&bound, &write_deny, &escape).await, ToolAuthorization::Allow { .. }));
    assert_eq!(policy(&escape.id), no_policy());

    let mut approval_config = config.clone();
    Arc::make_mut(&mut approval_config.value)["permission"]["rules"] = json!([{"tools":"Bash","decision":"ask"}]);
    let call = bash_call("ask-windows-command", "Write-Output fixture");
    let ToolAuthorization::Ask { action, basis, reviewer: ApprovalReviewer::User, .. } =
        authorize(&bound, &approval_config, &call).await else { panic!("the rule must open a human approval") };
    assert_eq!(action.device_directories.as_ref().unwrap()["ref"]["shell_claims"]["sandbox_features"], features);
    *fixture.sandbox_claim.lock().unwrap() = ("none", None);
    let approval = ApprovedTool {
        block_id: "windows-frozen-approval", started_seq: 12, format_version: 3,
        action: &action, reason: &basis, provenance: &ConfigProvenance {
            product_id: "product".into(), product_auth_version: 7, product_key_version: 3,
        },
    };
    assert!(matches!(bound.revalidate_approved(&approval_config, &call, &approval).await.unwrap(), ApprovedToolAuthorization::Allow));
    assert_eq!(policy(&call.id), bounded);
    assert_eq!(action.device_directories.as_ref().unwrap()["ref"]["shell_claims"]["sandbox_features"], features);

    let mut inconsistent = features.clone();
    inconsistent["read_deny"] = json!(true);
    for (index, declaration) in [None, Some(inconsistent)].into_iter().enumerate() {
        *fixture.sandbox_claim.lock().unwrap() = ("windows-acl-write", declaration);
        let call = bash_call(&format!("unverified-{index}"), "Write-Output fixture");
        let (basis, _) = denial(&authorize(&bound, &config, &call).await);
        assert_eq!(basis["code"], "DEVICE_PROTOCOL_VIOLATION");
        assert!(!bound.bash_prepared.lock().unwrap().contains_key(&call.id));
    }
    assert!(!fixture.operations().iter().any(|op| matches!(op.as_str(), "exec" | "file.read")));
}

// @scenario sandbox-capability-none@1540a643515bf0e2
// @scenario sandbox-permission-layers@1603dec01b4b8412
#[tokio::test]
async fn an_unbounded_command_is_trusted_whatever_the_device_reports_for_a_sandbox() {
    // No policy: the Engine does not look at the Device's sandbox at all (PM-23 "没有边界", DV-09).
    // (The wire itself is asserted by the integration test: executing needs a real Run's lease.)
    for sandbox in ["seatbelt", "none"] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", sandbox).await;
        let config = shell_preset(&fixture, "full_access");
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
        let ToolAuthorization::Allow { basis, .. } = authorize(&bound, &config, &bash_call("bare", COMMAND)).await else {
            panic!("an unbounded command is trusted")
        };
        assert_eq!(basis["code"], "no_boundary", "sandbox={sandbox}");
        assert!(basis.get("escalated").is_none(), "sandbox={sandbox}: an ordinary command is not an escape");
        assert!(!fixture.operations().iter().any(|op| op == "exec"), "prepare never dispatches");
    }
}

// @scenario sandbox-permission-layers@1603dec01b4b8412
#[tokio::test]
async fn a_bounded_command_is_trusted_on_the_engine_and_decided_by_the_device_whatever_its_sandbox() {
    // Bounded: the Engine prepares the same bounded plan whether or not the Device reports a sandbox.
    // The Device decides (DV-09/10); the Engine never pre-judges from `sandbox`, and never converts a
    // sandbox-less Device into a bare run or an approval. (The refusal itself is asserted end to end.)
    for sandbox in ["seatbelt", "none"] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", sandbox).await;
        let config = bounded_with_denies(&fixture, "attended", "cautious", json!([]));
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
        let ToolAuthorization::Allow { basis, .. } = authorize(&bound, &config, &bash_call("inside", COMMAND)).await else {
            panic!("sandbox={sandbox}: the Engine must hand the bounded policy to the Device")
        };
        assert_eq!(basis["code"], "sandbox_inside", "sandbox={sandbox}");
        assert_eq!(basis["sandbox"], sandbox, "the Device's claim is reported, not acted on by the Engine");
        assert!(basis.get("escalated").is_none());
        assert!(!fixture.operations().iter().any(|op| op == "exec"));
    }
}

// @scenario sandbox-execution@ea463bc21594ef77
// @scenario sandbox-permission-layers@1603dec01b4b8412
#[tokio::test]
async fn only_a_bounded_command_asks_the_device_to_verify_its_sandbox_and_the_plan_uses_that_answer() {
    // DV-09: the explicit probe is asked for exactly one case — a command that carries a sandbox
    // policy — and it is asked once, on the binding the command already has. The facts the command
    // is planned and allowed with are the Device's *measured* answer, never the ordinary read's.
    //
    // The fixture reports `none` on an ordinary capability read (what a Device that has not verified
    // its sandbox reports) and `bubblewrap` when asked to probe. A plan built from the ordinary read
    // would record `none`; the recorded basis proves the probe's answer is what was used.
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "none+probe:bubblewrap").await;
    let config = bounded_with_denies(&fixture, "attended", "cautious", json!([]));
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let ToolAuthorization::Allow { basis, .. } = authorize(&bound, &config, &bash_call("inside", COMMAND)).await else {
        panic!("a bounded command is handed to the Device")
    };
    assert_eq!(basis["code"], "sandbox_inside");
    assert_eq!(basis["sandbox"], "bubblewrap", "the measured answer, not the ordinary read's `none`");
    // Exactly one probe, after the ordinary read and the cwd stat, and before anything else.
    let probed = fixture
        .operations()
        .iter()
        .filter(|op| *op == "capabilities!probe")
        .count();
    assert_eq!(probed, 1, "{:?}", fixture.operations());
    assert_eq!(
        fixture.operations(),
        ["identity", "capabilities", "file.stat", "capabilities!probe"],
    );
    // Nothing was dispatched while planning, and the allowed command is stashed for its Run.
    assert!(!fixture.operations().iter().any(|op| op == "exec"));
    assert!(bound.bash_prepared.lock().unwrap().contains_key("inside"));
}

// @scenario sandbox-capability-none@1540a643515bf0e2
// @scenario sandbox-permission-layers@1603dec01b4b8412
#[tokio::test]
async fn nothing_but_a_bounded_command_asks_for_the_sandbox_probe() {
    // The other side of DV-09: every call that does not carry a sandbox policy reaches its answer
    // on the ordinary read alone, so it never asks and never starts a probe on the Device.
    let probed = |fixture: &Fixture| {
        fixture
            .operations()
            .iter()
            .filter(|op| *op == "capabilities!probe")
            .count()
    };
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);

    // No boundary (`write.allow: *`, no denies): trusted and bare, whatever the Device reports.
    // (Each call needs its own id: an allowed command stays stashed under it on the binding.)
    for (index, sandbox) in ["seatbelt", "none"].into_iter().enumerate() {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", sandbox).await;
        let config = shell_preset(&fixture, "full_access");
        let ToolAuthorization::Allow { basis, .. } = authorize(&bound, &config, &bash_call(&format!("bare-{index}"), COMMAND)).await else {
            panic!("an unbounded command is trusted")
        };
        assert_eq!(basis["code"], "no_boundary");
        assert_eq!(basis["sandbox"], sandbox, "the ordinary read is enough; no probe is asked");
        assert_eq!(probed(&fixture), 0, "sandbox={sandbox}: {:?}", fixture.operations());
        assert_eq!(fixture.operations(), ["identity", "capabilities", "file.stat"]);
    }

    // An authorized escape: no sandbox policy on the wire, so the sandbox is not asked about either.
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let config = bounded_with_denies(&fixture, "attended", "proceed", json!([]));
    let call = escape_call("escape", COMMAND, "the marker must land outside the writable scope");
    let ToolAuthorization::Allow { .. } = authorize(&bound, &config, &call).await else {
        panic!("an escape the attitude released must be allowed")
    };
    assert_eq!(probed(&fixture), 0, "{:?}", fixture.operations());

    // A refusal that never reaches a policy: a rule's `deny` stops before a sandbox could matter,
    // bounded permission or not. The engine reads no danger of its own out of a command's text
    // (PM-23): what a command may touch is the sandbox's to enforce, and whether it may run at all
    // is a rule's to say.
    for (id, command, source) in [
        ("denied", "printf remote-marker > escape-marker", "rule"),
    ] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
        let deny_marker = json!([{"tools":"Bash","agents":"*",
            "match":{"command_contains":"escape-marker"},"decision":"deny","reason":"never this command"}]);
        let config = bounded_with_denies(&fixture, "attended", "cautious", deny_marker);
        let (basis, _) = denial(&authorize(&bound, &config, &bash_call(id, command)).await);
        assert_eq!(basis["source"], source, "{id}");
        assert_eq!(probed(&fixture), 0, "{id}: {:?}", fixture.operations());
    }

    // An unavailable Shell cannot execute a command: refused on the ordinary read, nothing asked.
    let fixture = Fixture::start(WriteReply::Known).await;
    let config = bounded_with_denies(&fixture, "attended", "cautious", json!([]));
    let (basis, _) = denial(&authorize(&bound, &config, &bash_call("plain", "printf x")).await);
    assert_eq!(basis["code"], "DEVICE_UNSUPPORTED");
    assert_eq!(probed(&fixture), 0, "{:?}", fixture.operations());
    // Exactly the three allowed calls above are stashed (two unbounded, one released escape); every
    // refused call — dangerous, no Shell — stashed nothing.
    let stashed = bound.bash_prepared.lock().unwrap();
    let mut ids: Vec<_> = stashed.keys().cloned().collect();
    ids.sort();
    assert_eq!(ids, ["bare-0", "bare-1", "escape"]);
}

// @scenario sandbox-capability-none@1540a643515bf0e2
#[tokio::test]
async fn an_authorized_escape_sends_no_policy_and_drops_the_sessions_path_lists_from_the_wire() {
    // The session really declares non-empty path rules (asserted below). An escape the authorization
    // lets through — a rule that allows it, or the `proceed` attitude — sends the no-policy shape for
    // this one command: the declared read/write denies are no longer sandbox input (so a Device that
    // cannot enforce them, such as Windows, is not asked to), and the review record still names the
    // escape (SV-12 `escalated`), never the wire flags.
    // The rule cases match the one command the fixture will execute (`COMMAND` contains `remote-marker`).
    let rules = |decision: &str| json!([{"tools":"Bash","agents":"*",
        "match":{"command_contains":"remote-marker"},"decision":decision,"reason":"escape rule"}]);
    for (sandbox, presence, attitude, rules) in [
        ("seatbelt", "attended", "proceed", json!([])),
        ("none", "attended", "proceed", json!([])),
        ("seatbelt", "unattended", "cautious", rules("allow")),
        ("none", "unattended", "cautious", rules("allow")),
    ] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", sandbox).await;
        let config = bounded_with_denies(&fixture, presence, attitude, rules);
        // The session's own path rules are non-empty: this is what the escape must leave off the wire.
        assert_eq!(config.value["permission"]["paths"]["write"]["deny"], json!(["{workspace}/hidden"]));
        assert_eq!(config.value["permission"]["paths"]["read"]["deny"], json!(["{workspace}/private"]));
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
        let call = escape_call("escape", COMMAND, "the marker must land outside the writable scope");
        let ToolAuthorization::Allow { basis, .. } = authorize(&bound, &config, &call).await else {
            panic!("sandbox={sandbox} {presence}/{attitude}: an escape the authorization released must be allowed")
        };
        assert_eq!(basis["code"], "sandbox_escape", "sandbox={sandbox} {presence}/{attitude}: the decision type is kept in the record");
        assert!(!fixture.operations().iter().any(|op| op == "exec"), "prepare never dispatches");
    }
}

// @scenario sandbox-capability-none@1540a643515bf0e2
#[tokio::test]
async fn an_escape_that_nobody_authorized_opens_an_approval_whose_frozen_policy_is_the_no_policy_shape() {
    // Nobody released this escape (no rule, cautious + attended): it is "unsure" and goes to a human.
    // What is frozen for the approval is what will run once approved — the no-policy shape — and the
    // approval still says why (the model's escape reason), so the reviewer decides on the real action.
    for sandbox in ["seatbelt", "none"] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", sandbox).await;
        let config = bounded_with_denies(&fixture, "attended", "cautious", json!([]));
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
        let call = escape_call("ask-escape", "printf x > escape-marker", "needs the host toolchain");
        let ToolAuthorization::Ask { action, basis, reviewer, .. } = authorize(&bound, &config, &call).await else {
            panic!("sandbox={sandbox}: an unreleased escape must ask, not be refused")
        };
        assert_eq!(reviewer, ApprovalReviewer::User);
        assert_eq!(basis["code"], "sandbox_escape");
        assert_eq!(basis["escalated"], true);
        assert_eq!(basis["verdict"], "ask");
        assert!(action.bash_execution.unwrap().sandbox_paths.is_none());
        // Nothing ran: an asking call has no stashed plan.
        assert!(bound.bash_prepared.lock().unwrap().is_empty(), "sandbox={sandbox}");
        assert!(!fixture.operations().iter().any(|op| op == "exec"), "sandbox={sandbox}");
    }
}

// @proves T-23
#[tokio::test]
async fn bash_approval_requires_the_frozen_execution_before_device_contact() {
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let config = bounded_with_denies(&fixture, "attended", "cautious", json!([
        {"tools":"Bash", "decision":"ask"}
    ]));
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let call = bash_call("missing-execution", COMMAND);
    let ToolAuthorization::Ask { mut action, basis, .. } = authorize(&bound, &config, &call).await else {
        panic!("the command must require approval");
    };
    assert!(action.bash_execution.take().is_some());
    let approval = ApprovedTool {
        block_id: "missing-execution-approval",
        started_seq: 12,
        format_version: 3,
        action: &action,
        reason: &basis,
        provenance: &ConfigProvenance {
            product_id: "product".into(),
            product_auth_version: 7,
            product_key_version: 3,
        },
    };
    let before = fixture.operations();
    let ApprovedToolAuthorization::Deny { basis, .. } =
        bound.revalidate_approved(&config, &call, &approval).await.unwrap()
    else {
        panic!("a missing frozen execution must deny the approved call");
    };
    assert_eq!(basis["source"], "approval_device_facts");
    assert_eq!(fixture.operations(), before);
    assert!(bound.bash_prepared.lock().unwrap().is_empty());
}

// @scenario sandbox-permission-layers@1603dec01b4b8412
#[tokio::test]
async fn an_ask_rule_is_not_skipped_by_proceed_and_still_opens_the_approval() {
    // PM-21/PM-24 are unchanged: a rule that names this command for approval is not bypassed by the
    // `proceed` attitude. The approval is the rule's, so the model's escape reason is not its headline.
    for sandbox in ["seatbelt", "none"] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", sandbox).await;
        let config = bounded_with_denies(&fixture, "attended", "proceed", json!([{"tools":"Bash","agents":"*",
            "match":{"command_contains":"escape-marker"},"decision":"ask","reason":"escaped commands need a human"}]));
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
        let call = escape_call("rule-ask", "printf x > escape-marker", "needs the host toolchain");
        let ToolAuthorization::Ask { action, basis, .. } = authorize(&bound, &config, &call).await else {
            panic!("sandbox={sandbox}: an ask rule must still ask under proceed")
        };
        assert_eq!(basis["source"], "rule");
        assert_eq!(basis["rule_index"], 0);
        assert!(basis.get("escalated").is_none(), "the rule's question, not the escape's");
        assert!(action.bash_execution.unwrap().sandbox_paths.is_none());
        assert!(bound.bash_prepared.lock().unwrap().is_empty());
    }
}

// @scenario sandbox-permission-layers@1603dec01b4b8412
// @scenario permission-redline-env@a28fa08ecdc13df0
#[tokio::test]
async fn independent_refusals_survive_an_authorized_escape() {
    // The no-policy wire removes the session's path lists from the *sandbox input only*. Everything
    // that is not a sandbox boundary still refuses exactly as before.
    let deny_rule = json!([{"tools":"Bash","agents":"*",
        "match":{"command_contains":"escape-marker"},"decision":"deny","reason":"never this command"}]);
    for (label, call, config_rules, expected_source, expected_code) in [
        // An explicit tool rule denies the command: refuse before any approval, whatever the attitude.
        ("rule deny", escape_call("c", "printf x > escape-marker", "reason"), deny_rule.clone(), "rule", None),
        // An unreleased escape with nobody to approve it is refused by the disposition (PM-24).
        ("nobody present", escape_call("c", "printf x > escape-marker", "reason"), json!([]), "command", None),
    ] {
        let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
        let presence = if label == "nobody present" { "unattended" } else { "attended" };
        let config = bounded_with_denies(&fixture, presence, "cautious", config_rules);
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
        let (basis, _) = denial(&authorize(&bound, &config, &call).await);
        assert_eq!(basis["source"], expected_source, "{label}");
        assert_eq!(basis.get("code").and_then(Value::as_str), expected_code, "{label}");
        assert!(!fixture.operations().iter().any(|op| op == "exec"), "{label}");
    }
    // The engine keeps no list of sensitive paths of its own (PM-13): whether a path may be written
    // is the configuration's to say. A rule that denies writing `.env` refuses an authorized escape
    // just as it refuses any other call — the escape folds a sandbox boundary, not a rule.
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let deny_env = json!([{"tools":"Bash","agents":"*",
        "match":{"command_contains":".env"},"decision":"deny","reason":"never the env file"}]);
    let config = bounded_with_denies(&fixture, "attended", "cautious", deny_env);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let (basis, _) = denial(&authorize(&bound, &config, &escape_call("denied-env", "printf x > .env", "reason")).await);
    assert_eq!(basis["source"], "rule");
    assert!(basis.get("redline").is_none(), "{}", Value::Object(basis.clone()));
    // And with no such rule, the engine adds no refusal of its own: the call is judged by the sandbox
    // and the path rules alone.
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let config = bounded_with_denies(&fixture, "attended", "cautious", json!([]));
    let tools = DeviceTools::new().unwrap();
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let authorization = authorize(&bound, &config, &escape_call("bare-env", "printf x > .env", "reason")).await;
    assert!(!matches!(authorization, ToolAuthorization::Deny { .. }), "the engine refused on its own");
}

// @scenario permission-redline-env@a28fa08ecdc13df0
#[tokio::test]
async fn the_engine_reads_no_danger_out_of_a_command_of_its_own() {
    // The engine keeps no table of dangerous commands (PM-23): what a command may touch is the
    // sandbox's to enforce, and whether it may run at all is a rule's to say. A command that would
    // delete the root directory is therefore not refused by the engine on its own: with a sandbox
    // policy it is handed to that policy, and with no rule speaking it is allowed to run there.
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "seatbelt").await;
    let config = bounded_with_denies(&fixture, "attended", "cautious", json!([]));
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let ToolAuthorization::Allow { basis, .. } = authorize(&bound, &config, &bash_call("root-delete", "rm -rf /")).await else {
        panic!("the engine must not refuse this command on its own")
    };
    // Allowed, and allowed to run inside the sandbox: the policy is what stands behind it.
    assert_eq!(basis.get("source").and_then(Value::as_str), Some("command"), "{:?}", Value::Object(basis.clone()));
    assert_eq!(basis.get("code").and_then(Value::as_str), Some("sandbox_inside"), "{:?}", Value::Object(basis.clone()));
    // One rule is all it takes to forbid it, exactly as for any other command.
    let forbid = json!([{"tools":"Bash","agents":"*",
        "match":{"command_contains":"rm -rf"},"decision":"deny","reason":"never a recursive forced delete"}]);
    let config = bounded_with_denies(&fixture, "attended", "cautious", forbid);
    let (basis, _) = denial(&authorize(&bound, &config, &bash_call("root-delete-denied", "rm -rf /")).await);
    assert_eq!(basis["source"], "rule");
}

// @scenario sandbox-capability-none@1540a643515bf0e2
#[tokio::test]
async fn a_device_without_a_shell_is_refused_on_its_own_facts_even_when_the_escape_is_authorized() {
    // Shell capability is its own fact. `sandbox` says nothing about whether commands can run, and a
    // no-policy request cannot supply a missing Shell.
    let fixture = Fixture::start(WriteReply::Known).await;
    let config = bounded_with_denies(&fixture, "attended", "proceed", json!([]));
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    for call in [bash_call("plain", "printf x"), escape_call("escaped", "printf x", "reason")] {
        let (basis, _) = denial(&authorize(&bound, &config, &call).await);
        assert_eq!(basis["code"], "DEVICE_UNSUPPORTED", "{}", call.id);
        assert_eq!(basis["source"], "device_binding", "{}", call.id);
    }
    assert!(!fixture.operations().iter().any(|op| op == "exec"));
    assert!(bound.bash_prepared.lock().unwrap().is_empty());
}

// @scenario sandbox-capability-none@1540a643515bf0e2
#[tokio::test]
async fn an_authorized_escape_reaches_a_remote_http_device_with_no_policy_on_the_wire() {
    // The same proof as the integration test, over the HTTP transport: the Device's recorded
    // `exec.params.policy` is the no-policy shape, although the session declares non-empty path
    // rules and the Device reports a sandbox. Run through a real `advance()` so the dispatch has
    // a real lease. (The fixture runs the command itself when it reports `none`, and otherwise
    // records the policy; either way the recorded policy is the assertion.)
    use anywhere_engine_runtime::{
        execution::{AdvanceOutcome, AdvanceTarget, ResponsesRunModel, Terminal, advance},
        model_http::ResponsesClient,
        model_port::ModelPolicy,
    };
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, ScheduledAdmissionStore, NewSession,
            PreparedUserMessage, ProductSource, SessionAdmission,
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
        fn authorize_dispatch<'a>(&'a self, config: &'a EffectiveConfig, _: &'a anywhere_engine_store::store::LeaseToken) -> PortFuture<'a, Option<DevicePrincipal>> {
            self.authorize(config)
        }
    }
    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "product", product_auth_version: 7, product_key_version: 3, expires_at: f64::MAX,
    };
    for sandbox in ["seatbelt", "none"] {
        let data = tempfile::tempdir().unwrap();
        let db_path = data.path().join("fixture.db");
        let store = SqliteProvider::open(&db_path, NonZeroU16::MIN).await.unwrap();
        rusqlite::Connection::open(&db_path).unwrap().execute(
            "INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
             VALUES ('product', 'fixture', 'fixture-public-key', '2030-01-01T00:00:00Z', 7, 3)", [],
        ).unwrap();
        let SessionAdmission::Created(session) = store.create_session_current(
            NewSession {
                product: PRODUCT, request_id: "escape-wire-session", main_agent_id: "agent", metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("new session required") };
        // `Known`: the Device runs the command. With `none` the fixture really executes it bare.
        let device = Fixture::start_for_session(WriteReply::Known, &session, "/bin/sh", sandbox).await;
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
                            let event = if requests.len() == 1 {
                                json!({"type":"response.output_item.done","output_index":0,"item":{
                                    "type":"function_call","call_id":"escape-wire","name":"Bash",
                                    "arguments":json!({"command":COMMAND,"sandbox_escape_reason":"needs the host toolchain"}).to_string()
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
        // `proceed`: the attitude releases the escape, so no approval parks the Run.
        let mut config = bounded_with_denies(&device, "attended", "proceed", json!([]));
        Arc::make_mut(&mut config.value).insert("model".into(), json!({
            "name":"fixture-model","provider":"openai-responses","base_url":model_url,"max_retries":0,
        }));
        store.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "agent", request_id: "escape-wire-message",
            body: "Run the escaped fixture command", title: None, config: &pending_config(&config.value), metadata: None,
        }).await.unwrap();
        let tools = DeviceTools::new().unwrap();
        let opener = Opener::default();
        let bound = tools.bind_opener("product", &session, "agent", &opener, &DispatchAuthority);
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, "product", None, |config: &EffectiveConfig| {
            bound.declarations(config)
        }).with_agent_role(bound.agent_role());
        let result = tokio::time::timeout(std::time::Duration::from_secs(15), advance(
            &store,
            AdvanceTarget { product_id: PRODUCT.product_id, session_id: &session, agent_id: "agent", proposed_run_id: "escape-wire-run", holder: "fixture-node" },
            &model, &bound, std::future::pending(),
        )).await;
        serving.abort();
        assert!(matches!(result.unwrap().unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
        // The session really declares path rules; the wire still carries none of them.
        assert_eq!(config.value["permission"]["paths"]["read"]["deny"], json!(["{workspace}/private"]));
        let wire = device.exec_policy.lock().unwrap().clone().expect("the Device received an exec");
        assert_eq!(wire, no_policy(), "sandbox={sandbox}: an authorized escape carries no policy over HTTP");
        assert!(wire.get("sandbox_paths").is_none(), "sandbox={sandbox}");
        assert_eq!(device.operations().iter().filter(|op| *op == "exec").count(), 1, "exactly one exec");
    }
}

use pending_fixture_config::pending_config;

#[path = "../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
