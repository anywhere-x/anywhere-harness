//! `Bash.cwd` as a Device locator (device-locators.md), on the `prepare` path.
//!
//! Two synthetic Devices stand in for the active workspace's Device and a
//! second one only a non-active workspace references. These cover ordinary
//! authorization narrowing only: which Device an explicit `cwd` reaches, that
//! the default stays with the active workspace, that a Device no workspace
//! references is refused before contact, that `{workspace}` never takes its
//! value from the locator's directory or from `cwd`, and that command rules
//! are untouched.

use super::*;

const COMMAND: &str = "printf remote-marker > dispatched.txt";

/// The active workspace's Device (`ref`) and a second Device (`alt`) that only
/// the non-active workspace `other` references.
struct TwoDevices {
    active: Fixture,
    other: Fixture,
}

impl TwoDevices {
    async fn start() -> Self {
        Self {
            active: Fixture::start_shell(WriteReply::Known, "/bin/sh").await,
            other: Fixture::start_shell(WriteReply::Known, "/bin/sh").await,
        }
    }

    /// `bounded`: the session declares `{workspace}` as its only write scope,
    /// so a bounded command carries a path policy and `{workspace}` matters.
    /// Unbounded, nothing is writable and the command is trusted (no boundary).
    fn config(&self, bounded: bool, rules: Value) -> EffectiveConfig {
        let mut config = self.active.config(&["Bash"]);
        let value = Arc::make_mut(&mut config.value);
        value["workspaces"]["list"] = json!([
            {"id":"selected", "device":"ref", "path":"/workspace"},
            {"id":"other",    "device":"alt", "path":"/workspace"}
        ]);
        value["devices"]["list"] = json!([
            {"id":"ref", "type":"http", "root":"/device-root", "base_url": self.active.endpoint,
             "device_id": DEVICE, "token":{"$secret":{"kid":"test","nonce":"test","ct":"test"}}},
            {"id":"alt", "type":"http", "root":"/device-root", "base_url": self.other.endpoint,
             "device_id": DEVICE, "token":{"$secret":{"kid":"test","nonce":"test","ct":"test"}}}
        ]);
        let write_allow = if bounded { json!(["{workspace}"]) } else { json!([]) };
        let mut raw = json!({"permission":{
            "presence":"unattended", "attitude":"cautious", "description":"cwd locator fixture",
            "paths":{"write":{"allow":write_allow,"deny":[]}, "read":{"deny":[]}},
            "rules": rules,
        }});
        super::super::normalize::normalize_main_permission(&mut raw).unwrap();
        value.insert("permission".into(), raw["permission"].clone());
        config
    }

    fn config_with_roots(&self, bounded: bool, rules: Value) -> EffectiveConfig {
        let mut config = self.config(bounded, rules);
        let value = Arc::make_mut(&mut config.value);
        value["workspaces"]["list"] = json!([
            {"id":"selected", "device":"ref", "path":"/ref-root-a"},
            {"id":"selected-two", "device":"ref", "path":"/ref-root-b"},
            {"id":"other", "device":"alt", "path":"/alt-root-a"},
            {"id":"other-two", "device":"alt", "path":"/alt-root-b"}
        ]);
        config
    }

    fn bound<'a>(
        &'a self,
        tools: &'a DeviceTools,
        opener: &'a Opener,
        authority: &'a Authority,
    ) -> BoundDeviceTools<'a> {
        tools.bind_opener("product", "session", "agent", opener, authority)
    }
}

fn bash_call(id: &str, command: &str, cwd: Option<&str>) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "Bash".into(),
        side_effect: true,
        ..ToolCall::default()
    };
    call.arguments.insert("command".into(), Arg::String(command.into()));
    if let Some(cwd) = cwd {
        call.arguments.insert("cwd".into(), Arg::String(cwd.into()));
    }
    call
}

fn describe(outcome: &Result<ToolAuthorization, PortError>) -> String {
    match outcome {
        Ok(ToolAuthorization::Allow { .. }) => "Allow".to_owned(),
        Ok(ToolAuthorization::Deny { reason, .. }) => format!("Deny({reason})"),
        Ok(ToolAuthorization::InvalidParams { reason }) => format!("InvalidParams({reason})"),
        Ok(_) => "another authorization".to_owned(),
        Err(_) => "Err".to_owned(),
    }
}

fn assert_denied(outcome: Result<ToolAuthorization, PortError>, source: &str, what: &str) {
    let seen = describe(&outcome);
    match outcome {
        Ok(ToolAuthorization::Deny { basis, reason }) => {
            assert_eq!(basis["source"], source, "{what}: {reason}")
        }
        _ => panic!("{what}: expected Deny({source}), got {seen}"),
    }
}

#[tokio::test]
async fn an_explicit_cwd_runs_on_the_named_device_and_the_default_stays_home() {
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());

    let explicit = bash_call("x", COMMAND, Some("file://alt/workspace"));
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &explicit).await.unwrap() else {
        panic!("an explicit cwd on a workspace-referenced Device must prepare")
    };
    assert_eq!(basis["device_id"], "alt", "the command must run on alt");
    assert!(devices.other.operations().len() > before.1, "alt must be contacted");
    // The resolved location is kept beside the argument: the plan carries the
    // directory as alt's OS read it, while the locator the model wrote stays
    // the argument (and is what the frozen action's `arguments` record).
    {
        let prepared = bound.bash_prepared.lock().unwrap();
        assert_eq!(prepared["x"].cwd(), ("/workspace", Some("alt")));
    }

    // The next call without `cwd` still runs on the active workspace's Device.
    let plain = bash_call("y", COMMAND, None);
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &plain).await.unwrap() else {
        panic!("a call without cwd must keep using the active workspace")
    };
    assert_eq!(basis["device_id"], "ref");
    assert_eq!(basis["workspace"], "selected");
    let prepared = bound.bash_prepared.lock().unwrap();
    assert_eq!(prepared["y"].cwd(), ("/workspace", None));
}

#[tokio::test]
async fn a_device_no_workspace_references_is_refused_before_it_is_contacted() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(false, json!([]));
    Arc::make_mut(&mut config.value)["devices"]["list"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"hidden", "type":"http", "root":"/device-root",
            "base_url": devices.other.endpoint,
            "device_id": DEVICE, "token":{"$secret":{"kid":"test","nonce":"test","ct":"test"}}}));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    let call = bash_call("h", COMMAND, Some("file://hidden/workspace"));
    assert_denied(
        bound.prepare(&config, &call).await,
        "argument_validation",
        "a cwd on a Device no workspace references",
    );
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before
    );
    assert!(!bound.bash_prepared.lock().unwrap().contains_key("h"));
}

#[tokio::test]
async fn an_unknown_or_mismatched_cwd_locator_is_a_parameter_error() {
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    for (id, cwd) in [
        ("n", "file://ALT/workspace"),
        ("m", "file://nope/workspace"),
        ("b", "File://alt/workspace"),
        ("t", "file:/alt/workspace"),
        ("e", "file:///workspace"),
        ("s", "file://alt"),
    ] {
        let call = bash_call(id, COMMAND, Some(cwd));
        let outcome = bound.prepare(&config, &call).await;
        // A `cwd` is settled before any Device is chosen, so a malformed one is
        // reported as an invalid parameter; an id that resolves to nothing is a
        // denial. Either way it is refused and nothing is prepared.
        match &outcome {
            Ok(ToolAuthorization::InvalidParams { .. }) => {}
            Ok(ToolAuthorization::Deny { basis, .. }) => {
                assert_eq!(basis["source"], "argument_validation", "{cwd}")
            }
            _ => panic!("{cwd}: expected a parameter error, got {}", describe(&outcome)),
        }
        assert!(!bound.bash_prepared.lock().unwrap().contains_key(id), "{cwd}");
    }
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before,
        "no Device may be contacted for a cwd that does not resolve"
    );
}

#[tokio::test]
async fn a_locator_uses_all_declared_roots_of_its_target_device_only() {
    // `{workspace}` is the union of every declared root on the selected
    // Device. A locator onto `alt` receives alt's roots and never ref's roots
    // or the locator's cwd as an extra scope.
    let devices = TwoDevices::start().await;
    let config = devices.config_with_roots(true, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("w", COMMAND, Some("file://alt/workspace"));
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("a bounded command with an explicit cwd must still prepare (sandbox_inside)")
    };
    assert_eq!(basis["device_id"], "alt");
    assert_eq!(basis["code"], "sandbox_inside");
    let policy = bound.bash_prepared.lock().unwrap()["w"].policy();
    assert_eq!(
        policy["sandbox_paths"]["writable"],
        json!(["/alt-root-a", "/alt-root-b"]),
        "only the target Device's declared roots are writable: {policy}"
    );
    assert!(
        policy["sandbox_paths"]["writable"]
            .as_array()
            .is_some_and(|paths| paths.iter().all(|path| path != "/ref-root-a" && path != "/ref-root-b")),
        "roots from another Device must not leak into the target policy: {policy}"
    );
}


#[tokio::test]
async fn a_same_device_locator_unions_both_declared_roots() {
    let devices = TwoDevices::start().await;
    let config = devices.config_with_roots(true, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("same", COMMAND, Some("file://ref/workspace"));
    let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("a same-device locator must prepare")
    };
    let policy = bound.bash_prepared.lock().unwrap()["same"].policy();
    assert_eq!(
        policy["sandbox_paths"]["writable"],
        json!(["/ref-root-a", "/ref-root-b"]),
        "both roots declared on ref must be included: {policy}"
    );
}


#[tokio::test]
async fn deny_suffixes_expand_for_every_root_on_the_selected_device() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config_with_roots(true, json!([]));
    let permission = &mut Arc::make_mut(&mut config.value)["permission"];
    permission["paths"]["write"]["deny"] = json!(["{workspace}/hidden"]);
    permission["paths"]["read"]["deny"] = json!(["{workspace}/private"]);
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("deny-union", COMMAND, Some("file://alt/workspace"));
    let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("deny suffixes must be enforceable for every declared root")
    };
    let policy = bound.bash_prepared.lock().unwrap()["deny-union"].policy();
    assert_eq!(
        policy["sandbox_paths"]["write_denied"],
        json!(["/alt-root-a/hidden", "/alt-root-b/hidden"])
    );
    assert_eq!(
        policy["sandbox_paths"]["read_denied"],
        json!(["/alt-root-a/private", "/alt-root-b/private"])
    );
}

#[tokio::test]
async fn historical_cwd_is_only_the_default_location_and_never_a_scope_root() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config_with_roots(true, json!([]));
    let value = Arc::make_mut(&mut config.value);
    value.insert("__workspace_state".into(), json!({
        "current_workspace_id":"selected",
        "list":[{"id":"selected", "cwd":"/workspace"}]
    }));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("historical", COMMAND, None);
    let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("the historical cwd is a valid default location")
    };
    let prepared = bound.bash_prepared.lock().unwrap();
    assert_eq!(prepared["historical"].cwd().0, "/workspace");
    assert_eq!(
        prepared["historical"].policy()["sandbox_paths"]["writable"],
        json!(["/ref-root-a", "/ref-root-b"]),
        "historical cwd must not become a writable root"
    );
}

#[tokio::test]
async fn a_command_rule_denies_the_same_command_whatever_the_cwd() {
    // Bash argument rules match the command text, not the cwd (PM-02): a deny
    // keeps refusing whether the command runs at home or on another Device.
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([
        {"tools":"Bash", "decision":"deny", "match":{"command_contains":"remote-marker"}}
    ]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    // Control first, in isolation: the plain call must already be denied today.
    let control = bash_call("control", COMMAND, None);
    assert_denied(bound.prepare(&config, &control).await, "rule", "command deny (no cwd)");
    let before = (devices.active.operations().len(), devices.other.operations().len());
    let call = bash_call("b", COMMAND, Some("file://alt/workspace"));
    assert_denied(bound.prepare(&config, &call).await, "rule", "command deny (explicit cwd)");
    assert!(!bound.bash_prepared.lock().unwrap().contains_key("b"));
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before
    );
}

#[tokio::test]
async fn a_locator_naming_the_active_devices_own_workspace_keeps_the_workspace_root() {
    // permission.md:34 — when the active workspace and the target are on the
    // same Device, `{workspace}` is that workspace's root. A locator that
    // names the active Device itself is therefore the same directory as the
    // default, with the same writable scope, not a narrower one.
    let devices = TwoDevices::start().await;
    let config = devices.config(true, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("s", COMMAND, Some("file://ref/workspace"));
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("a locator for the active Device's own workspace must prepare")
    };
    assert_eq!(basis["device_id"], "ref");
    assert_eq!(basis["code"], "sandbox_inside");
    let (resolved, named, policy) = {
        let prepared = bound.bash_prepared.lock().unwrap();
        let (resolved, named) = prepared["s"].cwd();
        (resolved.to_owned(), named.map(str::to_owned), prepared["s"].policy())
    };
    assert_eq!((resolved.as_str(), named.as_deref()), ("/workspace", Some("ref")));
    assert!(
        policy["sandbox_paths"]["writable"]
            .as_array()
            .is_some_and(|paths| paths.iter().any(|path| path == "/workspace")),
        "{{workspace}} expands normally on the active Device: {policy}"
    );
}

#[tokio::test]
async fn an_explicit_subdirectory_cwd_is_resolved_as_written_and_keeps_the_workspace_root() {
    // device-locators.md:43 — the working-directory parameter only decides
    // where the command starts; `{workspace}` stays the active workspace's root
    // on that same Device, not the subdirectory.
    let devices = TwoDevices::start().await;
    fs::create_dir_all(devices.active.disk.path().join("letters/inbox")).unwrap();
    let config = devices.config(true, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("sub", COMMAND, Some("file://ref/workspace/letters/inbox"));
    let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("an existing subdirectory must prepare")
    };
    // Copy what is needed out of the plan and drop the guard before any
    // further `prepare`: stashing a plan takes the same lock.
    let (resolved, policy) = {
        let prepared = bound.bash_prepared.lock().unwrap();
        (prepared["sub"].cwd().0.to_owned(), prepared["sub"].policy())
    };
    assert_eq!(resolved, "/workspace/letters/inbox");
    let writable: Vec<&str> = policy["sandbox_paths"]["writable"]
        .as_array()
        .map(|paths| paths.iter().filter_map(|p| p.as_str()).collect())
        .unwrap_or_default();
    assert!(
        writable.contains(&"/workspace") && !writable.contains(&"/workspace/letters/inbox"),
        "cwd narrows where the command starts, not the writable root: {policy}"
    );
    // A directory the Device does not have is refused on the Device's own stat.
    let missing = bash_call("miss", COMMAND, Some("file://ref/workspace/nowhere"));
    let outcome = bound.prepare(&config, &missing).await;
    assert_denied(outcome, "device_binding", "a cwd that is not a directory on the Device");
    assert!(!bound.bash_prepared.lock().unwrap().contains_key("miss"));
}

#[tokio::test]
async fn the_tool_schema_declares_cwd_so_the_model_may_send_it() {
    // The schema is `additionalProperties: false`: a parameter the Engine
    // accepts but the schema withholds is one the model can never send validly.
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([]));
    let Some(tool) = bash::declaration(&config) else {
        panic!("Bash must be declared")
    };
    let properties = tool.parameters["properties"].as_object().expect("properties");
    assert!(properties.contains_key("cwd"), "{}", tool.parameters);
    assert_eq!(tool.parameters["additionalProperties"], json!(false));
    let mut keys: Vec<&str> = properties.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["command", "cwd", "intent", "sandbox_escape_reason", "timeout_ms"]);
    // `command` is the only required argument: omitting `cwd` keeps the default.
    assert_eq!(tool.parameters["required"], json!(["command"]));
}

/// Rule 1 of `device-locators.md`: an ordinary `cwd` takes the active
/// workspace's Device. A relative path is based on the workspace's directory,
/// an absolute one is handed to that Device as it is.
#[tokio::test]
async fn a_plain_cwd_runs_on_the_active_device_relative_to_the_workspace_or_absolute() {
    let devices = TwoDevices::start().await;
    fs::create_dir_all(devices.active.disk.path().join("letters/inbox")).unwrap();
    let config = devices.config(true, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before_other = devices.other.operations().len();
    for (id, cwd, expected) in [
        ("rel", "letters/inbox", "/workspace/letters/inbox"),
        ("dot", "./letters", "/workspace/letters"),
        ("abs", "/workspace/letters/inbox", "/workspace/letters/inbox"),
        ("up", "letters/inbox/..", "/workspace/letters"),
    ] {
        let call = bash_call(id, COMMAND, Some(cwd));
        let outcome = bound.prepare(&config, &call).await;
        let ToolAuthorization::Allow { basis } = outcome.unwrap() else {
            panic!("{cwd}: an ordinary cwd on the active Device must prepare")
        };
        assert_eq!(basis["device_id"], "ref", "{cwd}: the active Device, not a locator's");
        assert_eq!(basis["code"], "sandbox_inside", "{cwd}");
        let (resolved, named) = {
            let prepared = bound.bash_prepared.lock().unwrap();
            let (resolved, named) = prepared[id].cwd();
            (resolved.to_owned(), named.map(str::to_owned))
        };
        assert_eq!(resolved, expected, "{cwd}");
        assert_eq!(named, None, "{cwd}: an ordinary cwd names no Device");
    }
    assert_eq!(devices.other.operations().len(), before_other, "only the active Device is contacted");
}

#[tokio::test]
async fn a_plain_cwd_keeps_the_workspace_root_as_the_scope() {
    // device-locators.md:43 — the working directory only decides where the
    // command starts; `{workspace}` stays the active workspace's root.
    let devices = TwoDevices::start().await;
    fs::create_dir_all(devices.active.disk.path().join("letters/inbox")).unwrap();
    let config = devices.config(true, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = bash_call("scope", COMMAND, Some("letters/inbox"));
    let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
        panic!("an ordinary subdirectory cwd must prepare")
    };
    let policy = {
        let prepared = bound.bash_prepared.lock().unwrap();
        prepared["scope"].policy()
    };
    let writable: Vec<&str> = policy["sandbox_paths"]["writable"]
        .as_array()
        .map(|paths| paths.iter().filter_map(|p| p.as_str()).collect())
        .unwrap_or_default();
    assert_eq!(writable, ["/workspace"], "{{workspace}} is the workspace root, not cwd: {policy}");
}

#[tokio::test]
async fn a_plain_cwd_without_an_active_workspace_fails_before_dispatch() {
    // Rule 1: "没有可用活跃空间时，依赖它的位置参数在派发前失败". A plain
    // cwd depends on the active workspace; a locator does not.
    let devices = TwoDevices::start().await;
    let mut config = devices.config(false, json!([]));
    Arc::make_mut(&mut config.value)["workspaces"]["active"] = Value::Null;
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    let plain = bash_call("plain", COMMAND, Some("letters/inbox"));
    assert_denied(bound.prepare(&config, &plain).await, "device_binding", "a plain cwd with no active workspace");
    assert!(!bound.bash_prepared.lock().unwrap().contains_key("plain"));
    // The locator form does not depend on an active workspace (acceptance table).
    let located = bash_call("loc", COMMAND, Some("file://alt/workspace"));
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &located).await.unwrap() else {
        panic!("a locator cwd must still prepare without an active workspace")
    };
    assert_eq!(basis["device_id"], "alt");
    assert_eq!(devices.active.operations().len(), before.0, "the active Device is never reached for either");
}

#[tokio::test]
async fn a_cwd_the_device_cannot_confirm_as_a_directory_is_never_dispatched() {
    // device-locators.md:41 — the selected Device confirms `cwd` exists and is
    // a directory; when it does not, nothing is prepared and nothing runs.
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    for (id, cwd) in [
        ("miss-rel", "nowhere"),
        ("miss-abs", "/workspace/nowhere"),
        ("miss-loc", "file://alt/workspace/nowhere"),
        // A regular file is not a directory.
        ("file-rel", "hello.txt"),
    ] {
        let call = bash_call(id, COMMAND, Some(cwd));
        assert_denied(bound.prepare(&config, &call).await, "device_binding", cwd);
        assert!(!bound.bash_prepared.lock().unwrap().contains_key(id), "{cwd}");
    }
    for device in [&devices.active, &devices.other] {
        assert!(
            !device.operations().iter().any(|op| op == "exec"),
            "no command may be dispatched: {:?}",
            device.operations()
        );
    }
}

#[tokio::test]
async fn a_broken_file_prefix_never_falls_back_to_a_plain_cwd() {
    // Rule 4 holds for `cwd` in both of its forms: now that an ordinary path
    // is accepted, a value that merely resembles one but starts with `file:`
    // must still be a parameter error, never an ordinary path resolved against
    // the active workspace. Each of these would otherwise be a valid relative
    // path (`File://alt/workspace` is a legal directory name on POSIX).
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    for (id, cwd) in [
        ("upper", "File://alt/workspace"),
        ("mixed", "fIle://alt/workspace"),
        ("single", "file:/alt/workspace"),
        ("bare", "file:"),
        ("empty-id", "file:///workspace"),
        ("no-slash", "file://alt"),
    ] {
        let call = bash_call(id, COMMAND, Some(cwd));
        let outcome = bound.prepare(&config, &call).await;
        match &outcome {
            Ok(ToolAuthorization::InvalidParams { .. }) => {}
            Ok(ToolAuthorization::Deny { basis, .. }) => {
                assert_eq!(basis["source"], "argument_validation", "{cwd}")
            }
            _ => panic!("{cwd}: a broken locator must not be read as a plain cwd, got {}", describe(&outcome)),
        }
        assert!(!bound.bash_prepared.lock().unwrap().contains_key(id), "{cwd}");
    }
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before,
        "nothing is contacted for a cwd that is neither a plain path nor a locator"
    );
    // Control: a plain path that merely contains the word is still a plain path.
    let plain = bash_call("ok", COMMAND, Some("file"));
    assert!(matches!(bound.prepare(&config, &plain).await.unwrap(), ToolAuthorization::Allow { .. })
        || matches!(bound.prepare(&config, &plain).await.unwrap(), ToolAuthorization::Deny { .. }),
        "a plain path is decided on its own merits");
}

/// Bind as a subagent: the role decides which `agents` rules apply (PM-02).
fn bind_subagent<'a>(
    tools: &'a DeviceTools,
    opener: &'a Opener,
    authority: &'a Authority,
) -> BoundDeviceTools<'a> {
    let bound = tools.bind_device_run("product", "session", "agent", opener, authority);
    bound.agent_role().set(false).unwrap();
    bound
}

#[tokio::test]
async fn a_subagent_rule_narrows_cwd_the_same_way_whatever_the_cwd_form() {
    // The parent's restriction is a rule scoped to the subagent role. It must
    // hold for an explicit `cwd` in either form, and for the default, alike:
    // an explicit `cwd` is not a way around a role-scoped rule.
    let devices = TwoDevices::start().await;
    let config = devices.config(false, json!([
        {"tools":"Bash", "agents":"subagent", "decision":"deny", "match":{"command_contains":"remote-marker"}}
    ]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let subagent = bind_subagent(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    for (id, cwd) in [
        ("d", None),
        ("p", Some("letters/inbox")),
        ("l", Some("file://alt/workspace")),
    ] {
        let call = bash_call(id, COMMAND, cwd);
        assert_denied(subagent.prepare(&config, &call).await, "rule", "subagent-scoped deny");
        assert!(!subagent.bash_prepared.lock().unwrap().contains_key(id));
    }
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before,
        "a role-scoped rule is decided from configuration, before any Device"
    );
    // Control: the same rule does not bind the main agent, whose role it does not name.
    let main_tools = DeviceTools::new().unwrap();
    let main = devices.bound(&main_tools, &opener, &authority);
    let call = bash_call("main", COMMAND, None);
    assert!(matches!(main.prepare(&config, &call).await.unwrap(), ToolAuthorization::Allow { .. }),
        "the subagent-scoped rule must not bind the main agent");
}

#[tokio::test]
async fn a_cwd_is_re_judged_against_the_current_configuration_on_every_pass() {
    // Revalidation (`bash::revalidate`) re-runs `Args::parse` and `plan` over
    // the *current* configuration with the very same call. So whatever the
    // model wrote for `cwd` is settled again from scratch: a Device that has
    // since lost its workspace reference, or a cwd that is no longer a
    // directory, is refused on the second pass exactly as on the first.
    let devices = TwoDevices::start().await;
    fs::create_dir_all(devices.active.disk.path().join("letters")).unwrap();
    let config = devices.config(false, json!([]));
    let (tools, opener, authority) =
        (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let located = bash_call("loc", COMMAND, Some("file://alt/workspace"));
    let plain = bash_call("plain", COMMAND, Some("letters"));

    // First pass: both forms prepare.
    assert!(matches!(bound.prepare(&config, &located).await.unwrap(), ToolAuthorization::Allow { .. }));
    assert!(matches!(bound.prepare(&config, &plain).await.unwrap(), ToolAuthorization::Allow { .. }));
    bound.bash_prepared.lock().unwrap().clear();

    // The locator's Device loses its workspace reference (rule 2 no longer holds).
    let mut revoked = devices.config(false, json!([]));
    Arc::make_mut(&mut revoked.value)["workspaces"]["list"]
        .as_array_mut()
        .unwrap()
        .retain(|w| w["device"] != "alt");
    let before = devices.other.operations().len();
    assert_denied(bound.prepare(&revoked, &located).await, "argument_validation", "locator whose Device lost its reference");
    assert_eq!(devices.other.operations().len(), before, "refused before the Device is contacted again");

    // The plain cwd's directory is gone on the Device.
    fs::remove_dir(devices.active.disk.path().join("letters")).unwrap();
    assert_denied(bound.prepare(&config, &plain).await, "device_binding", "plain cwd that is no longer a directory");
    assert!(!bound.bash_prepared.lock().unwrap().contains_key("plain"));
}
