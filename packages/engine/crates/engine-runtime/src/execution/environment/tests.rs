use std::num::NonZeroU16;

use anywhere_engine_core::Message;
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource,
        ScheduledAdmissionStore,
        ProductStore, RunCommit, RunCommitOutcome, RunCommitStore, RunRowKind, RunVersion,
        SessionAdmission, ToolSourceResolution, ToolStateEntry,
    },
};
use serde_json::json;

use crate::{execution::record, run_state::RunState};

use super::*;

fn config() -> Value {
    json!({
        "model":{"provider":"openai","name":"model-a","input_types":["text/plain"]},
        "permission":{"description":"Review before writing"},
        "workspaces":{"active":"one","list":[
            {"id":"one","name":"Workspace One","device":"dev-one","path":"/one"},
            {"id":"two","name":"Workspace Two","device":"dev-two","path":"/two"},
        ]},
        "devices":{"list":[
            {"id":"dev-one","type":"local","root":"/root/one","name":"First","description":"First device description"},
            {"id":"dev-two","type":"local","root":"/root/two","name":"Second","description":"Second device description",
             "os":"windows","shell":"pwsh","shell_syntax":"powershell"},
        ]},
        "mcps":[{"name":"configured"}],
    })
}

fn produce(config: &Value, sources: &ToolSources, state: &ToolState) -> Option<Notice> {
    notice(config.as_object().unwrap(), true, sources, state, None).unwrap()
}

fn entry(value: Value) -> ToolStateEntry {
    ToolStateEntry {
        value,
        updated_run: "a-run".into(),
        updated_step: 0,
    }
}

fn previous(notice: Notice) -> ToolState {
    ToolState::from([(SOURCE.into(), entry(notice.snapshot))])
}

fn kinds(notice: &Notice) -> Vec<&str> {
    notice
        .messages
        .iter()
        .map(|message| message.kind.as_str())
        .collect()
}

// @proves CF-19 R-06
#[test]
fn verified_workspace_fields_match_an_explicit_declaration_and_do_not_survive_revocation() {
    use super::super::WorkspaceDeviceInfo;
    let input = config();
    let mut explicit = input.clone();
    let device = &mut explicit["devices"]["list"][1];
    device["os"] = json!("linux");
    device["shell"] = json!("/bin/sh");
    device["shell_syntax"] = json!("posix");
    let info = WorkspaceDeviceInfo { os: "linux".into(), shell: "/bin/sh".into(), shell_syntax: "posix".into() };
    let verified = BTreeMap::from([("dev-two".into(), info.clone()), ("unrelated".into(), info)]);
    let sources = ToolSources::new();
    let observed = |state: &ToolState| {
        notice(input.as_object().unwrap(), true, &sources, state, Some(&verified)).unwrap()
    };
    let expected = produce(&explicit, &sources, &ToolState::new()).unwrap();
    let first = observed(&ToolState::new()).unwrap();
    assert_eq!(first.snapshot, expected.snapshot);
    assert_eq!(first.messages, expected.messages);
    let prior = previous(first);
    assert!(observed(&prior).is_none());
    let revoked = produce(&input, &sources, &prior).unwrap();
    assert_eq!(kinds(&revoked), ["workspace_list_change"]);
    assert!(revoked.messages[0].content.contains("powershell"));
    assert!(!revoked.messages[0].content.contains("/bin/sh"));
    assert_eq!(input, config());
}

// @scenario subagent-model-reference@45e6248c631986fb
// @proves CF-19
#[test]
fn the_model_notice_shows_one_copyable_spelling_per_catalogue_entry() {
    let mut config = config();
    config["model"] = json!({"id":"glm","provider":"openai-responses","name":"glm-5.4","input_types":["text/plain"]});
    config["models"] = json!([
        {"id":"glm","label":"GLM-5.4","name":"glm-5.4","provider":"openai-responses",
         "thinking_levels":[{"id":"low"},{"id":"high"}],"default_thinking_level":"low"},
        {"id":"plain","name":"kimi-k3","provider":"openai-responses",
         "thinking_levels":[{"id":"low"},{"id":"high"}],"default_thinking_level":"low"},
        {"id":"twin-a","label":"Turbo Runner","name":"turbo-a","provider":"openai-responses",
         "input_types":["text/plain","image/png"],"thinking_levels":[{"id":"low"}],"default_thinking_level":"low"},
        {"id":"twin-b","label":"Turbo Runner","name":"turbo-b","provider":"openai-responses",
         "input_types":["text/plain"],"thinking_levels":[{"id":"low"}],"default_thinking_level":"low"},
    ]);
    config["subagent_model_ids"] = json!(["glm","plain","twin-a","twin-b"]);
    let sources = ToolSources::new();
    let state = ToolState::new();
    let initial = produce(&config, &sources, &state).unwrap();
    let text = &initial.messages[0].content;
    // The current-model line uses the display name, the same spelling as the catalogue.
    assert!(text.contains("- Model: `GLM-5.4`\n"), "{text}");
    assert!(text.contains("use a listed `model:level` choice (for example `GLM-5.4:low`)"), "{text}");
    // A unique display name: no model id anywhere.
    assert!(text.contains("- **`GLM-5.4`**\n  - Model choices: `GLM-5.4:low`, `GLM-5.4:high`"), "{text}");
    // No display name: the declared model name, still no protocol prefix.
    assert!(text.contains("- **`kimi-k3`**\n  - Model choices: `kimi-k3:low`, `kimi-k3:high`"), "{text}");
    // A shared display name: each entry shows its own id and capabilities.
    assert!(text.contains("- **`Turbo Runner`**\n  - Model ID: `twin-a`\n  - Input types: `text/plain`, `image/png`\n  - Model choices: `twin-a:low`"), "{text}");
    assert!(text.contains("- **`Turbo Runner`**\n  - Model ID: `twin-b`\n  - Input types: `text/plain`\n  - Model choices: `twin-b:low`"), "{text}");
    // No protocol prefix and no id for the unique entry.
    for hidden in ["openai-responses", "Model ID: `glm`", "Model ID: `plain`", "`glm:`", "`plain:`"] {
        assert!(!text.contains(hidden), "{hidden} reached the model notice: {text}");
    }
    // A collision outside the selectable scope is not a collision.
    config["subagent_model_ids"] = json!(["twin-a"]);
    let scoped = produce(&config, &sources, &previous(initial)).unwrap();
    let text = &scoped.messages[0].content;
    assert!(text.contains("- **`Turbo Runner`**\n  - Input types: `text/plain`, `image/png`\n  - Model choices: `Turbo Runner:low`"), "{text}");
    assert!(!text.contains("Model ID"), "{text}");
}

// @proves CF-19
// @scenario config-change-hints@cee0b3398160252b
// The display name is deliberately one copyable spelling with no protocol in
// it (the test above). But a switch MUST still be noticed when only the
// protocol changes: two providers can serve the same model name, and without a
// catalogue `id` the name alone is not an identity. Before this, the snapshot
// compared the display spelling only, so `{provider: a, name: x}` →
// `{provider: b, name: x}` produced no `model_switch` at all.
#[test]
fn a_model_switch_across_providers_is_noticed_even_when_the_display_name_stays_the_same() {
    let mut shared = config();
    shared["model"] = json!({"provider":"provider-a","name":"shared-name","input_types":["text/plain"]});
    let sources = ToolSources::new();
    let first = produce(&shared, &sources, &ToolState::new()).unwrap();
    assert_eq!(kinds(&first)[0], "model_init");
    assert!(first.messages[0].content.contains("- Model: `shared-name`"));
    let state = previous(first);

    // Same name, same capability, different provider: this is a model switch.
    shared["model"]["provider"] = json!("provider-b");
    let switched = produce(&shared, &sources, &state).unwrap();
    assert_eq!(kinds(&switched), ["model_switch"], "a protocol change with the same name is still a switch");
    let text = &switched.messages[0].content;
    assert!(text.contains("Model Switched"), "{text}");
    // The spelling is the same on both sides, so the body says what changed:
    // the connection, not the model.
    assert!(text.contains("served through a different connection"), "{text}");
    assert!(!text.contains("Previous model"), "{text}");
    // The display channel stays free of the protocol and keeps one spelling.
    for hidden in ["provider-a", "provider-b"] {
        assert!(!text.contains(hidden), "{hidden} reached the model notice: {text}");
    }
    // The new snapshot remembers what was switched to, so the same config is
    // now unchanged, and switching back is noticed again.
    let settled = previous(switched);
    assert!(produce(&shared, &sources, &settled).is_none());
    shared["model"]["provider"] = json!("provider-a");
    assert_eq!(kinds(&produce(&shared, &sources, &settled).unwrap()), ["model_switch"]);

    // With an `id` the id IS the identity (CF-23: it is the product's model
    // identity). The same id on another provider is not a switch, and a
    // different id is one even when name and provider all read the same.
    let mut identified = config();
    identified["model"] = json!({"id":"m-1","provider":"provider-a","name":"shared-name","input_types":["text/plain"]});
    let first = produce(&identified, &sources, &ToolState::new()).unwrap();
    let state = previous(first);
    identified["model"]["provider"] = json!("provider-b");
    assert!(produce(&identified, &sources, &state).is_none(), "the id is the identity, not the provider under it");
    identified["model"]["id"] = json!("m-2");
    assert_eq!(kinds(&produce(&identified, &sources, &state).unwrap()), ["model_switch"]);
    // Connection-only changes stay out of the comparison (CF-19).
    let mut tuned = config();
    tuned["model"]["temperature"] = json!(0.2);
    let first = produce(&tuned, &sources, &ToolState::new()).unwrap();
    let mut retuned = tuned.clone();
    retuned["model"]["temperature"] = json!(0.9);
    assert!(produce(&retuned, &sources, &previous(first)).is_none());

    // A snapshot written before the key existed has none. That absence alone
    // is not a switch: the first step after it must not claim one.
    let mut before = config();
    before["model"] = json!({"provider":"provider-a","name":"shared-name","input_types":["text/plain"]});
    let mut after = before.clone();
    after["model"]["provider"] = json!("provider-b");
    let mut legacy = previous(produce(&before, &sources, &ToolState::new()).unwrap());
    legacy.get_mut(SOURCE).unwrap().value["model"]
        .as_object_mut().unwrap().remove("key");
    assert!(produce(&after, &sources, &legacy).is_none(), "a key-less prior snapshot is not a connection change");
    // WHEN the gap closes (CF-19). A snapshot is written back only together
    // with a notice, so a key-less snapshot is not mended by a step that has
    // nothing to say. It is mended by the next step that DOES say something —
    // any other difference, here a permission change — and from then on the
    // connection is compared again. Pin the whole arc so the window is a
    // known, bounded one rather than an accident:
    // The key never reaches the model, and the snapshot keeps it out of the
    // display spelling: the public shape of the notice is unchanged.
    let fresh = produce(&after, &sources, &ToolState::new()).unwrap();
    assert!(fresh.messages.iter().all(|message| !message.content.contains("provider-b/shared-name")));
    assert_eq!(fresh.snapshot["model"]["key"], json!("provider-b/shared-name"));
    assert_eq!(fresh.snapshot["model"]["identity"], json!("shared-name"));
    let identified = produce(&identified, &sources, &ToolState::new()).unwrap();
    assert_eq!(identified.snapshot["model"]["key"], json!("id:m-2"), "an id is the key when there is one");
}

// @proves CF-19
// @scenario config-change-hints@cee0b3398160252b
// A snapshot written before the comparison key existed has none (CF-19). Such
// a snapshot is not mended by a step that has nothing else to say, because a
// snapshot is only written back together with a notice. This test pins the
// exact arc so the gap is bounded and visible: while unmended, a same-name
// provider change is not detected; the first step with any other difference
// writes the key back without claiming a switch; from then on it is detected.
#[test]
fn a_key_less_snapshot_is_mended_by_the_next_notice_and_detection_resumes_after_it() {
    let sources = ToolSources::new();
    let mut config = config();
    config["model"] = json!({"provider":"provider-a","name":"shared-name","input_types":["text/plain"]});
    let mut legacy = previous(produce(&config, &sources, &ToolState::new()).unwrap());
    legacy.get_mut(SOURCE).unwrap().value["model"]
        .as_object_mut().unwrap().remove("key");

    // 1. Unmended and otherwise identical: nothing is said, and nothing is
    //    written — the caller only persists a snapshot that comes with a notice.
    assert!(produce(&config, &sources, &legacy).is_none());
    assert!(legacy[SOURCE].value["model"].get("key").is_none());
    //    So a same-name provider change is still not detected at this point.
    config["model"]["provider"] = json!("provider-b");
    assert!(produce(&config, &sources, &legacy).is_none(), "not yet mended: no detection");

    // 2. The next step with any other difference mends it. The notice is about
    //    that difference only — it does not claim a model switch.
    config["permission"]["description"] = json!("Ask before every write");
    let mended = produce(&config, &sources, &legacy).unwrap();
    assert_eq!(kinds(&mended), ["permission_switch"], "mending never announces a switch");
    assert!(!mended.messages[0].content.contains("Model Switched"));
    assert_eq!(mended.snapshot["model"]["key"], json!("provider-b/shared-name"), "the key is now in the snapshot");

    // 3. Detection resumes on the very next step.
    let state = previous(mended);
    config["model"]["provider"] = json!("provider-a");
    let switched = produce(&config, &sources, &state).unwrap();
    assert_eq!(kinds(&switched), ["model_switch"], "after mending the connection is compared again");
    assert!(switched.messages[0].content.contains("served through a different connection"));
    for hidden in ["provider-a", "provider-b"] {
        assert!(!switched.messages[0].content.contains(hidden));
    }
}

// @proves CF-19
#[test]
fn model_notices_track_only_the_public_main_agent_catalogue() {
    let mut config = config();
    config["models"] = json!([
        {"id":"selectable", "label":"First choice", "description":"Review long documents",
         "api_key":"private-example",
         "context_window_tokens":12000, "default_thinking_level":"low",
         "thinking_levels":[{"id":"low"},{"id":"high","extra_body":{"internal":true}}]},
        {"id":"default-only", "label":"Unlisted default"},
    ]);
    config["subagent_model_ids"] = json!(["selectable"]);
    let sources = ToolSources::new();
    let state = ToolState::new();
    let no_catalogue = produce(&json!({}), &sources, &state).unwrap();
    assert!(no_catalogue.messages[0].content.contains("No models are available for subagents."));
    let initial = produce(&config, &sources, &state).unwrap();
    assert!(initial.messages[0].content.contains("First choice"));
    assert!(initial.messages[0].content.contains("Review long documents"));
    assert!(initial.messages[0].content.contains("Model choices: `First choice:low`, `First choice:high`"));
    assert!(!initial.messages[0].content.contains("default_thinking_level"));
    assert!(!initial.messages[0].content.contains("default-only"));
    assert!(!initial.messages[0].content.contains("private-example"));
    assert!(!initial.messages[0].content.contains("internal"));
    let child = notice(config.as_object().unwrap(), false, &sources, &state, None).unwrap().unwrap();
    assert!(!child.messages[0].content.contains("selectable"));
    assert!(!child.messages[0].content.contains("available for subagents"));

    let state = previous(initial);
    let mut previous_format = state.clone();
    previous_format.get_mut(SOURCE).unwrap().value["model"]
        .as_object_mut().unwrap().remove("catalogue_format");
    let refreshed = produce(&config, &sources, &previous_format).unwrap();
    assert_eq!(kinds(&refreshed), ["model_switch"]);
    assert!(refreshed.messages[0].content.contains("Model choices: `First choice:low`, `First choice:high`"));
    assert!(produce(&config, &sources, &previous(refreshed)).is_none());

    config["models"][0]["api_key"] = json!("different-example");
    config["models"][0]["thinking_levels"][1]["extra_body"] = json!({"internal":false});
    config["models"][0]["default_thinking_level"] = json!("high");
    assert!(produce(&config, &sources, &state).is_none());

    config["model"]["name"] = json!("model-b");
    let switched = produce(&config, &sources, &state).unwrap();
    assert_eq!(kinds(&switched), ["model_switch"]);
    assert!(switched.messages[0].content.contains("- Current model: `model-b`"));
    assert!(switched.messages[0].content.contains("`First choice:low`"));
    assert!(!switched.messages[0].content.contains("selectable"), "a unique display name hides the id");
    assert!(switched.messages[0].content.contains("Review long documents"));

    let state = previous(switched);
    config["models"][0]["description"] = json!("Review changes across files");
    let updated = produce(&config, &sources, &state).unwrap();
    assert_eq!(kinds(&updated), ["model_switch"]);
    assert!(updated.messages[0].content.contains("Subagent models updated."));
    assert!(updated.messages[0].content.contains("Review changes across files"));
    assert!(!updated.messages[0].content.contains("Review long documents"));
    assert!(produce(&config, &sources, &previous(updated)).is_none());

    let mut legacy = state.clone();
    legacy.get_mut(SOURCE).unwrap().value["model"].as_object_mut().unwrap()
        .remove("subagent_models");
    assert_eq!(kinds(&produce(&config, &sources, &legacy).unwrap()), ["model_switch"]);
    config["subagent_model_ids"] = json!([]);
    let cleared = produce(&config, &sources, &state).unwrap();
    assert_eq!(kinds(&cleared), ["model_switch"]);
    assert!(cleared.messages[0].content.contains("No models are available for subagents."));
    assert!(produce(&config, &sources, &previous(cleared)).is_none());
}

// @scenario config-change-hints@cee0b3398160252b
#[test]
fn workspace_guidance_groups_by_device_and_keeps_current_directory_distinct() {
    let mut input = config();
    let sources = ToolSources::new();
    input["workspaces"]["list"].as_array_mut().unwrap().truncate(1);
    let first = produce(&input, &sources, &ToolState::new()).unwrap();
    let body = &first.messages[2].content;
    for field in ["dev-one", "First device description", "Workspace One", "/one", "Shell syntax:"] {
        assert_eq!(body.matches(field).count(), 1, "{field}: {body}");
    }
    assert!(body.contains("Current Working Directory: `/one`"));
    assert!(!body.contains("Available Workspaces"));
    assert!(!body.contains("dev-two"));

    let mut multi = config();
    multi["workspaces"]["list"].as_array_mut().unwrap().push(json!({
        "id":"other", "name":"Second folder", "device":"dev-one", "path":"/shared"
    }));
    multi["__workspace_state"] = json!({"current_workspace_id":"one", "list":[{"id":"one","cwd":"/working"}]});
    let grouped = produce(&multi, &sources, &ToolState::new()).unwrap();
    let text = &grouped.messages[2].content;
    for field in ["dev-one", "First device description", "dev-two", "Second device description",
                  "Workspace One", "Workspace Two", "Second folder", "`/one`", "`/working`", "`/shared`", "`/two`"] {
        assert_eq!(text.matches(field).count(), 1, "{field}: {text}");
    }
    assert!(text.contains("Current Working Directory: `/working`"));
    assert!(text.find("dev-one").unwrap() < text.find("Second folder").unwrap());
    assert!(text.find("Second folder").unwrap() < text.find("dev-two").unwrap());
    let mut switched = multi.clone();
    switched["workspaces"]["active"] = json!("two");
    let combined = produce(&switched, &sources, &previous(first)).unwrap();
    assert_eq!(kinds(&combined), ["workspace_list_change", "workspace_switch"]);
    let combined_text = combined.messages.iter().map(|m| m.content.as_str()).collect::<Vec<_>>().join("\n");
    assert_eq!(combined_text.matches("Second device description").count(), 1);
    assert_eq!(combined_text.matches("Current Working Directory: `/two`").count(), 1);
    assert!(combined.messages[1].content.contains("`two`"));

    let mut changed = multi.clone();
    changed["devices"]["list"][0]["shell"] = json!("/bin/example");
    let update = produce(&changed, &sources, &previous(grouped)).unwrap();
    assert_eq!(kinds(&update), ["workspace_list_change"]);
    assert_eq!(update.messages[0].content.matches("/bin/example").count(), 1);
    assert!(produce(&changed, &sources, &previous(update)).is_none());
}

// @scenario config-change-hints@cee0b3398160252b
// @scenario environment-notice@d9a6a1f8e98c05af
#[test]
fn independent_catalogue_changes_are_each_visible_in_the_next_notice() {
    let config = config();
    let sources = ToolSources::new();
    let first = produce(&config, &sources, &ToolState::new()).unwrap();
    assert_eq!(
        kinds(&first),
        ["model_init", "permission_init", "workspace_init"]
    );
    let workspace = &first.messages[2].content;
    for field in [
        "/one",
        "/two",
        "Primary",
        "Other",
        "dev-one",
        "dev-two",
        "Second device description",
        "powershell",
    ] {
        assert!(workspace.contains(field), "missing {field}");
    }
    let state = previous(first);
    for (pointer, changed) in [
        ("/workspaces/list/1/path", "/new-root"),
        ("/devices/list/1/name", "Renamed Device"),
        ("/devices/list/1/description", "Updated purpose"),
        ("/devices/list/1/shell_syntax", "bash"),
    ] {
        let mut next = config.clone();
        *next.pointer_mut(pointer).unwrap() = json!(changed);
        let update = produce(&next, &sources, &state).unwrap();
        assert_eq!(
            kinds(&update),
            ["workspace_list_change"],
            "change: {pointer}"
        );
        assert!(
            update.messages[0].content.contains(changed),
            "change: {pointer}"
        );
        assert_eq!(update.snapshot["location"], state[SOURCE].value["location"]);
        assert_ne!(
            update.snapshot["workspaces"],
            state[SOURCE].value["workspaces"]
        );
        assert!(produce(&next, &sources, &previous(update)).is_none());
    }

    let mut renamed = config;
    renamed["model"]["name"] = json!("model-b");
    renamed["devices"]["list"][1]["name"] = json!("Renamed Device");
    let update = produce(&renamed, &sources, &state).unwrap();
    assert_eq!(kinds(&update), ["model_switch", "workspace_list_change"]);
    assert!(update.messages[0].content.contains("model-a"));
    assert!(update.messages[0].content.contains("model-b"));
    assert!(update.messages[1].content.contains("Renamed Device"));
    assert!(produce(&renamed, &sources, &previous(update)).is_none());
}

// @scenario config-change-hints@cee0b3398160252b
#[test]
fn notice_compares_only_declared_fields_and_uses_explicit_fallback_once() {
    let config = config();
    let sources = ToolSources::new();
    let state = previous(produce(&config, &sources, &ToolState::new()).unwrap());
    let mut next = config.clone();
    next["model"]["temperature"] = json!(0.7);
    assert!(produce(&next, &sources, &state).is_none());
    next["model"]["input_types"] = json!(["text/plain", "image/png"]);
    let model = produce(&next, &sources, &state).unwrap();
    assert_eq!(kinds(&model), ["model_switch"]);
    assert!(
        model.messages[0]
            .content
            .contains("Input capability changed")
    );
    let mut old = state.clone();
    old.get_mut(SOURCE).unwrap().value["version"] = json!(0);
    assert_eq!(
        kinds(&produce(&config, &sources, &old).unwrap()),
        ["model_init", "permission_init", "workspace_init"]
    );

    let mut switched = config.clone();
    switched["workspaces"]["active"] = json!("two");
    let update = produce(&switched, &sources, &state).unwrap();
    assert_eq!(kinds(&update), ["workspace_switch"]);
    let text = &update.messages[0].content;
    assert!(text.contains("Current Working Directory: `/two`"));
    assert!(!text.contains("had been removed"));
    assert!(!text.contains("Available Workspaces"));

    for applied in [true, false] {
        let mut input = switched.clone();
        if !applied {
            input["workspaces"]["active"] = json!("");
        }
        let mut saved = state.clone();
        let fallback = entry(json!({
            "request_id":"follow-up-1", "previous_workspace_id":"one", "workspace_id":"two",
            "reason":"device_removed", "applied":applied,
        }));
        saved.insert("workspace_fallback".into(), fallback.clone());
        let update = produce(&input, &sources, &saved).unwrap();
        assert_eq!(kinds(&update), ["workspace_switch"]);
        let body = &update.messages[0].content;
        assert!(body.contains("previous workspace `one` had been removed"));
        assert!(!body.contains("follow-up-1"));
        if applied {
            assert!(body.contains("Parent fallback workspace `two` was selected"));
            assert!(body.contains("Current Working Directory: `/two`"));
        } else {
            assert!(body.contains("No valid parent fallback"));
            assert!(body.contains("relative file and command tools have no default location"));
        }
        let mut accepted = previous(update);
        accepted.insert("workspace_fallback".into(), fallback);
        assert!(produce(&input, &sources, &accepted).is_none());
    }
}

// @scenario environment-notice@d9a6a1f8e98c05af
// @scenario inventory-conflicts@88465aaefc5d1efd
#[test]
fn tool_source_notice_uses_current_declarations_and_public_reason_only() {
    let mut config = config();
    let fail = |name: &str| ToolSourceResolution {
        name: name.into(),
        kind: "mcp".into(),
        status: ToolSourceStatus::Failed,
        tools: None,
        reason: Some("not_ready".into()),
        detail: Some(Map::from_iter([(
            "private".into(),
            json!("private-fixture-detail"),
        )])),
    };
    let mut sources = ToolSources::from([
        ("configured".into(), fail("configured")),
        ("removed".into(), fail("removed")),
    ]);
    let first = produce(&config, &sources, &ToolState::new()).unwrap();
    assert_eq!(
        kinds(&first),
        [
            "model_init",
            "permission_init",
            "workspace_init",
            "tool_unavailable"
        ]
    );
    assert_eq!(
        first.snapshot["unavailable"],
        json!({"configured":"not_ready"})
    );
    let note = &first.messages[3].content;
    assert!(note.contains("not_ready"));
    assert!(!note.contains("private-fixture-detail"));
    let old = previous(first);
    assert!(produce(&config, &sources, &old).is_none());
    sources.insert(
        "configured".into(),
        ToolSourceResolution {
            status: ToolSourceStatus::Ok,
            tools: Some(Vec::new()),
            reason: None,
            detail: None,
            ..fail("configured")
        },
    );
    let recovered = produce(&config, &sources, &old).unwrap();
    assert_eq!(kinds(&recovered), ["tool_recovered"]);
    assert_eq!(recovered.snapshot["unavailable"], json!({}));
    assert!(produce(&config, &sources, &previous(recovered)).is_none());
    config["mcps"] = json!([]);
    assert!(produce(&config, &sources, &old).is_none());
}

// @scenario boundary-injection@af67b7f30b8e4674
// @scenario config-change-hints@cee0b3398160252b
// @scenario environment-notice@d9a6a1f8e98c05af
#[tokio::test]
async fn original_boundary_is_remembered_after_losing_the_receipt_and_claim() {
    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "environment-runtime-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runtime-environment.db");
    let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    writer
        .product_put(
            PRODUCT.product_id,
            "Fixture",
            "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n",
        )
        .await
        .unwrap();
    let SessionAdmission::Created(session_id) = writer
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create",
                main_agent_id: "main",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh test session")
    };
    let config = config();
    let send = |request_id, config: Value| {
        let writer = &writer;
        let session_id = &session_id;
        async move {
            writer
                .submit_pending_message(PreparedUserMessage {
                    product: PRODUCT,
                    session_id,
                    agent_id: "main",
                    request_id,
                    body: request_id,
                    title: None,
                    config: &pending_config(config.as_object().unwrap()),
                    metadata: None,
                })
                .await
                .unwrap();
        }
    };
    send("initial", config.clone()).await;
    let old_lease = writer
        .acquire_lease(&session_id, "main", "before-fault")
        .await
        .unwrap()
        .unwrap()
        .token;
    let run = RunState::open_from_store(&writer, PRODUCT.product_id, &session_id, "main", "original", &old_lease)
        .await
        .unwrap()
        .unwrap()
        .state;
    assert!(!run.environment_notice_committed(0));
    let committed = run.committed();
    let empty_sources = Default::default();
    let notice = notice(
        &committed.config.as_ref().unwrap().value,
        true,
        committed.tool_sources.as_sources().unwrap_or(&empty_sources),
        &committed.tool_state,
        None,
    )
    .unwrap()
    .unwrap();
    let notice = record::environment_notice(run.identity(), 0, notice).unwrap();
    assert_eq!(notice.kind, RunRowKind::BoundaryNotice);
    assert_eq!(notice.source_key, "environment:original:0");
    let mut expected_reminders: Vec<_> = notice.content["messages"]
        .as_array().unwrap().iter().cloned()
        .map(|message| crate::message_codec::decode_message(message).unwrap())
        .collect();
    let row = [notice];
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session_id,
        agent_id: "main",
        run_id: "original",
        lease: &old_lease,
        expected: RunVersion {
            revision: committed.version.revision,
            journal_seq: committed.version.journal_seq,
        },
        rows: &row,
    };
    let RunCommitOutcome::Committed { delta, .. } = writer.commit_run(request).await.unwrap() else {
        panic!("first boundary must commit");
    };
    for reminder in &mut expected_reminders {
        let Message::SystemReminder(reminder) = reminder else { panic!("expected environment reminder") };
        reminder.timestamp = delta.occurred_at;
    }
    // The interrupted owner never applies its commit receipt to RunState.
    assert!(!run.environment_notice_committed(0));
    let mut next = config;
    next["workspaces"]["active"] = json!("two");
    send("input-after-commit", next).await;
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE lease SET expires_at = 0")
        .unwrap();
    let successor = peer
        .acquire_lease(&session_id, "main", "successor")
        .await
        .unwrap()
        .unwrap()
        .token;
    let loaded = RunState::open_from_store(&peer, PRODUCT.product_id, &session_id, "main", "unused", &successor)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.kind, OpenedRunKind::Resumed);
    let mut resumed = loaded.state;
    assert_eq!(resumed.identity().run_id, "original");
    assert!(resumed.environment_notice_committed(0));
    assert!(!resumed.environment_notice_committed(1));
    resumed.read_before_model(&peer).await.unwrap();
    assert!(resumed.environment_notice_committed(0));
    let restored_reminders: Vec<_> = resumed.committed().context.iter()
        .filter(|message| matches!(message, Message::SystemReminder(_)))
        .cloned()
        .collect();
    assert_eq!(restored_reminders, expected_reminders);
    assert_eq!(
        resumed.committed().config.as_ref().unwrap().value["workspaces"]["active"],
        "two"
    );
    assert_eq!(
        resumed.committed().tool_state[SOURCE].value["location"]["workspace_id"],
        "one"
    );
    let kinds: Vec<_> = resumed
        .committed()
        .context
        .iter()
        .filter_map(|message| match message {
            Message::SystemReminder(reminder) => Some(reminder.kind.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["model_init", "permission_init", "workspace_init"]);
}

use pending_fixture_config::pending_config;

#[path = "../../../tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
