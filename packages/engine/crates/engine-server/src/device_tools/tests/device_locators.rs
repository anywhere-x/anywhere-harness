//! Device locators and selected-Device workspace permission scopes.
//!
//! The fixtures distinguish the active workspace used for default routing from
//! the configured roots used to match the selected Device's real paths.

use super::*;

/// The active workspace's Device (`ref`) and a second Device (`alt`) that only
/// the non-active workspace `other` references.
struct TwoDevices {
    active: Fixture,
    other: Fixture,
}

impl TwoDevices {
    async fn start() -> Self {
        Self {
            active: Fixture::start(WriteReply::Known).await,
            other: Fixture::start(WriteReply::Known).await,
        }
    }

    fn config(&self, tools: &[&str]) -> EffectiveConfig {
        let mut config = self.active.config(tools);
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

/// What `prepare` returned, in a form a failing assertion can print.
fn describe(outcome: &Result<ToolAuthorization, PortError>) -> &'static str {
    match outcome {
        Ok(ToolAuthorization::Allow { .. }) => "Allow",
        Ok(ToolAuthorization::Deny { .. }) => "Deny",
        Ok(_) => "another authorization",
        Err(_) => "Err",
    }
}

/// Require a preparation-time refusal with the given basis `source`. Every
/// `Failure` from `prepare_file` surfaces as `Deny`, so the source is what
/// tells a parameter error from a permission denial.
fn assert_denied(outcome: Result<ToolAuthorization, PortError>, source: &str, what: &str) {
    match outcome {
        Ok(ToolAuthorization::Deny { basis, reason }) => {
            assert_eq!(basis["source"], source, "{what}: {reason}")
        }
        Ok(ToolAuthorization::Allow { .. }) => panic!("{what}: expected Deny, got Allow"),
        Ok(_) => panic!("{what}: expected Deny, got another authorization"),
        Err(error) => panic!("{what}: expected Deny, got Err({error})"),
    }
}

#[tokio::test]
async fn a_locator_reaches_the_named_non_active_device_and_the_default_stays_home() {
    let devices = TwoDevices::start().await;
    let config = devices.config(&["Read", "List"]);
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    // Only `alt` has this file: reaching it proves the locator picked `alt`.
    fs::write(devices.other.disk.path().join("hello.txt"), "from alt\n").unwrap();
    let explicit = call("x", "Read", Some("file://alt/workspace/hello.txt"));
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &explicit).await.unwrap() else {
        panic!("a locator for a workspace-referenced Device must be allowed to prepare")
    };
    assert_eq!(basis["resolved_file"]["resolved_path"], "/workspace/hello.txt");
    let after = devices.other.operations();
    assert!(
        after.iter().any(|op| op == "file.stat"),
        "alt must have been contacted: {after:?}"
    );
    assert!(
        !devices.active.operations().iter().any(|op| op == "file.stat"),
        "the active Device must not be contacted for a locator naming alt"
    );

    // The next call without a locator is still resolved by the active workspace.
    let before_active = devices.active.operations().len();
    let plain = call("y", "Read", Some("hello.txt"));
    let ToolAuthorization::Allow { basis } = bound.prepare(&config, &plain).await.unwrap() else {
        panic!("an ordinary path must keep using the active workspace")
    };
    assert_eq!(basis["resolved_file"]["resolved_path"], "/workspace/hello.txt");
    let contacted = devices.active.operations();
    assert!(
        contacted[before_active..].iter().any(|op| op == "file.stat"),
        "the plain path must go to the active Device: {:?}",
        &contacted[before_active..]
    );
    let before_other = devices.other.operations().len();
    bound.prepare(&config, &plain).await.unwrap();
    assert_eq!(devices.other.operations().len(), before_other);
}

#[tokio::test]
async fn a_device_no_workspace_references_is_refused_before_it_is_contacted() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Read"]);
    let value = Arc::make_mut(&mut config.value);
    // `hidden` is declared but no workspace references it.
    value["devices"]["list"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"hidden", "type":"http", "root":"/device-root",
            "base_url": devices.other.endpoint,
            "device_id": DEVICE, "token":{"$secret":{"kid":"test","nonce":"test","ct":"test"}}}));
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before_active = devices.active.operations().len();
    let before_other = devices.other.operations().len();
    let hidden = call("h", "Read", Some("file://hidden/workspace/hello.txt"));
    assert_denied(
        bound.prepare(&config, &hidden).await,
        "argument_validation",
        "a Device no workspace references",
    );
    assert_eq!(devices.other.operations().len(), before_other);
    assert_eq!(devices.active.operations().len(), before_active);
    assert!(!bound.prepared.lock().unwrap().contains_key("h"));
}

#[tokio::test]
async fn an_unknown_or_mismatched_device_id_is_a_parameter_error() {
    let devices = TwoDevices::start().await;
    let config = devices.config(&["Read"]);
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    // Case mismatch is not the same id (rule 2: exact match).
    for (id, path) in [
        ("n", "file://ALT/workspace/hello.txt"),
        ("m", "file://nope/workspace/hello.txt"),
        ("b", "File://alt/workspace/hello.txt"),
        ("t", "file:/alt/workspace/hello.txt"),
        ("e", "file:///workspace/hello.txt"),
    ] {
        let call = call(id, "Read", Some(path));
        assert_denied(bound.prepare(&config, &call).await, "argument_validation", path);
        assert!(!bound.prepared.lock().unwrap().contains_key(id));
    }
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before,
        "no Device may be contacted for an id that does not resolve"
    );
}

// @scenario project-workspace-permission-union@c545b158b5bcdad2
#[tokio::test]
async fn workspace_scopes_include_each_declared_root_on_the_selected_device() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Write"]);
    let value = Arc::make_mut(&mut config.value);
    value["workspaces"]["list"] = json!([
        {"id":"selected", "device":"ref", "path":"/workspace/project"},
        {"id":"second", "device":"ref", "path":"/workspace/second"},
        {"id":"other", "device":"alt", "path":"/workspace/alternate"}
    ]);
    value.insert("__workspace_state".into(), json!({"current_workspace_id":"selected", "list":[
        {"id":"selected", "cwd":"/workspace/remembered"},
        {"id":"second", "cwd":"/workspace/unrelated"},
        {"id":"other", "cwd":"/workspace/unrelated"}
    ]}));
    value["permission"]["paths"]["write"]["deny"] = json!(["{workspace}/blocked.txt"]);
    for root in ["project", "second", "remembered"] {
        fs::create_dir(devices.active.disk.path().join(root)).unwrap();
    }
    fs::create_dir(devices.other.disk.path().join("alternate")).unwrap();
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);

    let before_active = devices.active.operations().len();
    for (id, path) in [
        ("cross-device", "file://alt/workspace/alternate/hello.txt"),
        ("no-active", "file://alt/workspace/alternate/explicit.txt"),
    ] {
        if id == "no-active" {
            Arc::make_mut(&mut config.value)["workspaces"].as_object_mut().unwrap().remove("active");
        }
        let write = call(id, "Write", Some(path));
        let ToolAuthorization::Allow { basis } = bound.prepare(&config, &write).await.unwrap() else {
            panic!("{path} must use alt's declared workspace root");
        };
        assert_eq!(basis["resolved_file"]["device_id"], "alt");
        let _ = message(bound.execute(&config, &write).await, ToolStatus::Completed);
    }
    for name in ["hello.txt", "explicit.txt"] {
        assert!(devices.other.disk.path().join("alternate").join(name).is_file());
    }
    let borrowed = call("borrowed", "Write", Some("file://alt/workspace/project/hello.txt"));
    assert_denied(bound.prepare(&config, &borrowed).await, "path", "alt cannot borrow ref's root");
    assert_eq!(devices.active.operations().len(), before_active);

    Arc::make_mut(&mut config.value)["workspaces"]["active"] = json!("selected");
    let before_other = devices.other.operations().len();
    for (id, path, actual) in [
        ("same-device", "file://ref/workspace/second/located.txt", "second/located.txt"),
        ("declared", "/workspace/project/home.txt", "project/home.txt"),
        ("default-cwd", "../second/relative.txt", "second/relative.txt"),
        ("absolute", "/workspace/second/absolute.txt", "second/absolute.txt"),
    ] {
        let write = call(id, "Write", Some(path));
        let ToolAuthorization::Allow { basis } = bound.prepare(&config, &write).await.unwrap() else {
            panic!("{path} must fall inside a declared root on ref");
        };
        assert_eq!(basis["resolved_file"]["resolved_path"], format!("/workspace/{actual}"));
        let _ = message(bound.execute(&config, &write).await, ToolStatus::Completed);
        assert!(devices.active.disk.path().join(actual).is_file());
    }
    let remembered = call("remembered", "Write", Some("outside.txt"));
    assert_denied(bound.prepare(&config, &remembered).await, "path", "cwd outside every declared root");
    assert!(!devices.active.disk.path().join("remembered/outside.txt").exists());
    let blocked = call("blocked-second", "Write", Some("/workspace/second/blocked.txt"));
    assert_path_denial(&devices.active, &bound, &config, &blocked, RESOLVED_DENIAL).await;
    assert!(!devices.active.disk.path().join("second/blocked.txt").exists());
    assert_eq!(config.value["workspaces"]["active"], "selected");
    assert_eq!(devices.other.operations().len(), before_other);
}

#[tokio::test]
async fn workspace_denials_and_invalid_roots_fail_closed_on_an_explicit_device() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Read", "Write"]);
    let value = Arc::make_mut(&mut config.value);
    value["workspaces"]["list"][1]["path"] = json!("/workspace/alternate");
    value["permission"]["paths"]["write"]["deny"] = json!(["{workspace}/hidden.txt"]);
    value["permission"]["paths"]["read"]["deny"] = json!(["{workspace}/hidden.txt"]);
    fs::create_dir(devices.other.disk.path().join("alternate")).unwrap();
    fs::write(devices.other.disk.path().join("alternate/hidden.txt"), "hidden").unwrap();
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    for (id, tool) in [("read-deny", "Read"), ("write-deny", "Write")] {
        let blocked = call(id, tool, Some("file://alt/workspace/alternate/hidden.txt"));
        assert_path_denial(&devices.other, &bound, &config, &blocked, RESOLVED_DENIAL).await;
    }
    let read = call("read-outside", "Read", Some("file://alt/workspace/hello.txt"));
    assert!(matches!(bound.prepare(&config, &read).await.unwrap(), ToolAuthorization::Allow { .. }));

    for (index, path) in ["/workspace/missing", "/workspace/hello.txt", "relative"].into_iter().enumerate() {
        let value = Arc::make_mut(&mut config.value);
        let roots = value["workspaces"]["list"].as_array_mut().unwrap();
        roots.truncate(2);
        roots.push(json!({"id":"invalid", "device":"alt", "path":path}));
        // Add a second root on alt even though the first one would allow the write.
        let write = call(&format!("invalid-{index}"), "Write", Some("file://alt/workspace/alternate/hello.txt"));
        let ToolAuthorization::Deny { basis, reason } = bound.prepare(&config, &write).await.unwrap() else {
            panic!("{path}: an invalid root must stop a call with a workspace denial");
        };
        assert_eq!(basis["source"], "tool_config");
        assert!(reason.contains("workspace root could not be verified"), "{path}: {reason}");
    }
    Arc::make_mut(&mut config.value)["permission"]["paths"]["write"]["deny"] = json!([]);
    let write = call("invalid-allow-only", "Write", Some("file://alt/workspace/alternate/hello.txt"));
    let ToolAuthorization::Deny { basis, reason } = bound.prepare(&config, &write).await.unwrap() else {
        panic!("an invalid root must fail closed with a workspace allowance alone");
    };
    assert_eq!(basis["source"], "tool_config");
    assert!(reason.contains("workspace root could not be verified"), "{reason}");
    assert!(devices.active.operations().is_empty());
}

#[tokio::test]
async fn a_workspace_root_uses_the_real_directory_returned_by_device_stat() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Read"]);
    let value = Arc::make_mut(&mut config.value);
    // The fixture resolves /workspace/alias.txt to /workspace/.env on alt.
    // The configured lexical alias cannot match the actual file directly.
    value["workspaces"]["list"][1]["path"] = json!("/workspace/alias.txt");
    value["permission"]["paths"]["read"]["deny"] = json!(["{workspace}/hidden.txt"]);
    let real_root = devices.other.disk.path().join(".env");
    fs::create_dir(&real_root).unwrap();
    fs::write(real_root.join("hidden.txt"), "hidden").unwrap();
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let call = call("real-root", "Read", Some("file://alt/workspace/.env/hidden.txt"));
    assert_path_denial(&devices.other, &bound, &config, &call, RESOLVED_DENIAL).await;
    assert!(devices.active.operations().is_empty());
}

#[tokio::test]
async fn path_rules_judge_the_target_devices_own_real_path() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Read"]);
    let value = Arc::make_mut(&mut config.value);
    // The deny is scoped to `alt` and written against the path alt reports.
    // A `device_paths` entry is complete: the write scope is mandatory.
    value["permission"]["device_paths"] = json!({"alt":{
        "write":{"allow":[],"deny":[]},
        "read":{"deny":["/workspace/hello.txt"]}
    }});
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let denied = call("d", "Read", Some("file://alt/workspace/hello.txt"));
    let ToolAuthorization::Deny { basis, reason } = bound.prepare(&config, &denied).await.unwrap()
    else {
        panic!("alt's own read deny must refuse the read on alt")
    };
    assert_eq!(basis["source"], "path", "{reason}");
    // The same deny does not touch the active Device, which has no such rule.
    let allowed = call("a", "Read", Some("hello.txt"));
    assert!(
        matches!(bound.prepare(&config, &allowed).await.unwrap(), ToolAuthorization::Allow { .. }),
        "the active Device has no such deny"
    );
}

/// PM-02 (permissions.md:176): argument rules match the effective argument as
/// written; the real-path declaration does not change what they match. A
/// locator therefore takes part in `path_matches` as the text the model wrote.
/// This pins only the narrowing half: a `deny` written against the locator text
/// refuses the call before any Device is contacted.
#[tokio::test]
async fn an_argument_rule_denying_the_locator_text_refuses_before_any_contact() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Read"]);
    Arc::make_mut(&mut config.value)
        .get_mut("permission")
        .unwrap()["rules"] = json!([
        {"tools":"Read", "decision":"deny", "match":{"path_matches":"file://alt/**"}}
    ]);
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let before = (devices.active.operations().len(), devices.other.operations().len());
    let refused = call("r", "Read", Some("file://alt/workspace/hello.txt"));
    let outcome = bound.prepare(&config, &refused).await;
    assert_denied(outcome, "rule", "a deny on the locator text");
    assert_eq!(
        (devices.active.operations().len(), devices.other.operations().len()),
        before,
        "an argument-rule deny is decided from configuration alone"
    );
    assert!(!bound.prepared.lock().unwrap().contains_key("r"));
}

#[tokio::test]
async fn copy_file_selects_each_device_from_the_two_path_arguments() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["CopyFile"]);
    Arc::make_mut(&mut config.value)["permission"]["paths"]["write"]["allow"] =
        json!(["{workspace}"]);
    let tools = DeviceTools::new().unwrap();
    let opener = Opener::default();
    let authority = Authority::current();
    let bound = devices.bound(&tools, &opener, &authority);
    for (id, source, target, destination) in [
        ("plain", "hello.txt", "local.txt", &devices.active),
        ("mixed", "hello.txt", "file://alt/workspace/remote.txt", &devices.other),
    ] {
        let copy = copy_call(id, source, target);
        let ToolAuthorization::Allow { basis } = bound.prepare(&config, &copy).await.unwrap()
        else {
            panic!("{id}: copy was refused");
        };
        assert_eq!(basis["resolved_paths"]["source"]["device_id"], "ref");
        assert_eq!(basis["resolved_paths"]["target"]["device_id"], if id == "plain" { "ref" } else { "alt" });
        let result = message(bound.execute(&config, &copy).await, ToolStatus::Completed);
        let filename = target.rsplit('/').next().unwrap();
        assert_eq!(fs::read_to_string(destination.disk.path().join(filename)).unwrap(), "é中\n", "{}", result.content);
    }
    assert!(!devices.active.disk.path().join("remote.txt").exists());

    let mut no_active = config.clone();
    Arc::make_mut(&mut no_active.value)["workspaces"].as_object_mut().unwrap().remove("active");
    let explicit = copy_call("explicit", "file://alt/workspace/hello.txt", "file://ref/workspace/returned.txt");
    let ToolAuthorization::Allow { basis } = bound.prepare(&no_active, &explicit).await.unwrap()
    else {
        panic!("two locators do not need an active workspace");
    };
    assert_eq!(basis["resolved_paths"]["source"]["device_id"], "alt");
    assert_eq!(basis["resolved_paths"]["target"]["device_id"], "ref");
    let _ = message(bound.execute(&no_active, &explicit).await, ToolStatus::Completed);
    assert_eq!(fs::read_to_string(devices.active.disk.path().join("returned.txt")).unwrap(), "é中\n");
    let blocked = copy_call("no-active", "hello.txt", "file://alt/workspace/no-active.txt");
    let ToolAuthorization::Deny { basis, .. } = bound.prepare(&no_active, &blocked).await.unwrap() else {
        panic!("a plain path requires an active workspace");
    };
    assert_eq!(basis["code"], "NO_ACTIVE_WORKSPACE");

    let mut legacy = copy_call("legacy", "hello.txt", "legacy.txt");
    legacy.arguments.insert("source_workspace".into(), Arg::String("selected".into()));
    legacy.arguments.insert("target_workspace".into(), Arg::String("selected".into()));
    let before = (devices.active.operations().len(), devices.other.operations().len());
    assert!(matches!(bound.prepare(&config, &legacy).await.unwrap(), ToolAuthorization::InvalidParams { .. }));
    assert_eq!((devices.active.operations().len(), devices.other.operations().len()), before);
}

#[tokio::test]
async fn copy_file_applies_each_devices_policy_before_any_transfer() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["CopyFile"]);
    Arc::make_mut(&mut config.value)["permission"]["device_paths"] = json!({
        "ref": {"read":{"deny":["{workspace}/hello.txt"]},"write":{"allow":["/workspace"]}},
        "alt": {"read":{"deny":["{workspace}/blocked.txt"]},"write":{"allow":["{workspace}"],"deny":["{workspace}/blocked.txt"]}}
    });
    fs::write(devices.other.disk.path().join("blocked.txt"), "preserve").unwrap();
    let tools = DeviceTools::new().unwrap();
    let opener = Opener::default();
    let authority = Authority::current();
    let bound = devices.bound(&tools, &opener, &authority);
    let denied_read = copy_call("denied-read", "hello.txt", "file://alt/workspace/no-copy.txt");
    assert_path_denial(&devices.active, &bound, &config, &denied_read, SOURCE_DENIAL).await;
    assert!(!devices.other.disk.path().join("no-copy.txt").exists());

    let denied_write = copy_call("denied-write", "file://alt/workspace/hello.txt", "file://alt/workspace/blocked.txt");
    assert_path_denial(&devices.other, &bound, &config, &denied_write, RESOLVED_DENIAL).await;
    assert_eq!(fs::read_to_string(devices.other.disk.path().join("blocked.txt")).unwrap(), "preserve");

    let denied_alt_source = copy_call("denied-alt-source", "file://alt/workspace/blocked.txt", "file://ref/workspace/no-copy.txt");
    assert_path_denial(&devices.other, &bound, &config, &denied_alt_source, SOURCE_DENIAL).await;
    assert!(!devices.active.disk.path().join("no-copy.txt").exists());

    let outside = copy_call("outside-workspace", "file://alt/workspace/hello.txt", "file://alt/device-root/no-scope.txt");
    assert_denied(bound.prepare(&config, &outside).await, "path", "target outside alt's roots");
    assert!(!devices.other.disk.path().join("no-scope.txt").exists());
    assert!(devices.active.operations().iter().chain(&devices.other.operations()).all(|op| matches!(op.as_str(), "identity" | "capabilities" | "file.stat")));

    let before = (devices.active.operations().len(), devices.other.operations().len());
    let unknown = copy_call("unknown-target", "hello.txt", "file://unknown/workspace/out.txt");
    assert_denied(bound.prepare(&config, &unknown).await, "argument_validation", "unknown target");
    assert_eq!((devices.active.operations().len(), devices.other.operations().len()), before);
}

#[tokio::test]
async fn attachment_denials_use_the_named_devices_workspace_roots() {
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["Read"]);
    let value = Arc::make_mut(&mut config.value);
    value["workspaces"]["list"][1]["path"] = json!("/device-root/media");
    value["permission"]["paths"]["read"]["deny"] = json!(["{workspace}/private.png"]);
    let media = devices.other.disk.path().join("media");
    fs::create_dir(&media).unwrap();
    for name in ["private.png", "public.png"] {
        fs::write(media.join(name), b"image").unwrap();
    }
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let run = RunIdentity {
        product_id: "product".into(), session_id: "session".into(),
        agent_id: "agent".into(), run_id: "attachment-run".into(),
    };
    let mut attachment = Attachment {
        uri: None,
        device_id: "alt".into(), path: "/device-root/media/private.png".into(),
        mime_type: "image/png".into(), size: 5, ..Attachment::default()
    };
    assert!(bound.read_attachment(&run, &config, &attachment, 5).await.is_none());
    assert!(!devices.other.operations().iter().any(|op| op == "file.read"));
    attachment.path = "/device-root/media/public.png".into();
    assert_eq!(bound.read_attachment(&run, &config, &attachment, 5).await.as_deref(), Some(b"image".as_slice()));
    assert!(devices.active.operations().is_empty());
}

// @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
// @proves DV-36 DV-52
#[tokio::test]
async fn copy_file_over_direct_http_copies_files_of_any_size_in_chunks() {
    // DV-36: a copy does not depend on the file size, over a direct HTTP
    // Device exactly as over the other bindings. The old bound was one read;
    // a source past it used to fail as RESOURCE_EXHAUSTED (and, before that,
    // a source between 1 MiB and 16 MiB failed as DEVICE_PROTOCOL_VIOLATION
    // over HTTP while the same copy succeeded over reverse WS).
    let devices = TwoDevices::start().await;
    let mut config = devices.config(&["CopyFile"]);
    Arc::make_mut(&mut config.value)["permission"]["paths"]["write"]["allow"] =
        json!(["{workspace}"]);
    let (tools, opener, authority) = (DeviceTools::new().unwrap(), Opener::default(), Authority::current());
    let bound = devices.bound(&tools, &opener, &authority);
    let mib: u64 = 1024 * 1024;
    let source = devices.other.disk.path().join("large.bin");
    // `edge` is exactly the old bound, `over` is past it, `well_over` is
    // several chunks past it.
    for (name, size) in [("inside", 4 * mib), ("edge", 16 * mib), ("over", 16 * mib + 1), ("well_over", 20 * mib)] {
        let body: Vec<u8> = (0..size).map(|index| (index % 251) as u8).collect();
        fs::write(&source, &body).unwrap();
        let target = format!("{name}.bin");
        let writes_before = devices.active.operations().iter().filter(|op| *op == "file.write").count();
        let copy = copy_call(name, "file://alt/workspace/large.bin", &target);
        let ToolAuthorization::Allow { .. } = bound.prepare(&config, &copy).await.unwrap() else {
            panic!("{name}: copy was refused");
        };
        let completion = bound.execute(&config, &copy).await;
        let landed = devices.active.disk.path().join(&target);
        let done = match completion {
            ToolCompletion::Result(message) | ToolCompletion::WithFileChange { result: message, .. } => message,
            _ => panic!("{name}: the copy ended without a tool message; source ops {:?}; target ops {:?}",
                devices.other.operations(), devices.active.operations()),
        };
        assert_eq!(done.outcome, ToolStatus::Completed, "{name}: {}", done.content);
        assert_eq!(done.content, format!("copied {size} bytes"), "{name}");
        assert_eq!(fs::read(&landed).unwrap(), body, "{name}: the target holds the source bytes");
        let writes = devices.active.operations().iter().filter(|op| *op == "file.write").count() - writes_before;
        // begin + one append per chunk + commit; nothing larger than a chunk.
        let chunks: usize = usize::try_from(size.div_ceil(mib)).unwrap();
        assert_eq!(writes, chunks + 2, "{name}: begin, {chunks} appends and commit");
    }
}
