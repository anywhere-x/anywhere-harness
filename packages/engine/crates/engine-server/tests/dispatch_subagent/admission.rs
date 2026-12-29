use super::{Engine, MAIN, Responses, StatusCode, Value, eventually, json};

// @scenario subagent-contract@31db12d98c944cf7
// @scenario subagent-description-validation@61878357c84f11dd
// @scenario subagent-definition-identity@274e85ff9d15cc36
// @proves CF-11 SA-12
#[tokio::test]
async fn invalid_definitions_never_enter_the_inbox_and_omitted_labels_fall_back_to_name() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine
        .post(
            "/sessions/create",
            json!({"request_id":"subagent-catalogue", "main_agent_id":MAIN}),
        )
        .await;
    let session = created["session_id"].as_str().unwrap();
    let model_config = model.model("catalogue-fixture", "catalogue-fixture");
    let input = |definitions: Value| {
        json!({
            "session_id":session, "request_id":"catalogue-message",
            "input":{"kind":"message","text":"Check the configured subagent catalogue"},
            "config":{
                "agent":{"model_policy":{"model_id":"catalogue-fixture"},"tools":[]},
                "models":[model_config],
                "permission":{"preset":"readonly"},
                "subagents":definitions
            },
        })
    };

    let mut invalid = vec![
        (json!({}), "subagents"),
        (json!([false]), "subagents[0]"),
        (
            json!([{"description":"Inspect the fixture"}]),
            "subagents[0].name",
        ),
        (
            json!([{"name":"","description":"Inspect the fixture"}]),
            "subagents[0].name",
        ),
        (
            json!([{"name":"bad\0name","description":"Inspect the fixture"}]),
            "subagents[0].name",
        ),
        (json!([{"name":"explore"}]), "subagents[0].description"),
        (
            json!([{"name":"explore","description":"Inspect the fixture","label":true}]),
            "subagents[0].label",
        ),
        (
            json!([
                {"name":"explore","description":"Inspect the fixture"},
                {"name":"explore","description":"Duplicate identity"},
            ]),
            "subagents[1].name",
        ),
    ];
    invalid.extend(
        [json!(""), json!(" \t"), Value::Null, json!(7), json!([])]
            .map(|description| {
                (
                    json!([{"name":"explore","description":description}]),
                    "subagents[0].description",
                )
            }),
    );
    for (definitions, field) in invalid {
        let (status, response) = engine
            .post_response("/sessions/inputs/submit", input(definitions))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {response}");
        assert_eq!(response["error"]["code"], "INVALID_CONFIG");
        assert!(response["error"]["message"].as_str().unwrap().starts_with(field), "{field}: {response}");
    }

    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            input(json!([{"name":"explore","description":"Inspect the fixture"}])),
        )
        .await;
    assert_eq!(receipt, json!({"request_id":"catalogue-message","status":"accepted"}));
    let turn = model.next().await;
    let definitions = turn.request["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["role"] == "system")
        .filter_map(|item| item["content"].as_str())
        .find(|text| text.starts_with("<available-subagent-templates>\n"))
        .expect("model receives the admitted definitions");
    assert!(definitions.contains(r#"<template name="explore" label="explore">Inspect the fixture</template>"#));
    turn.finish("Catalogue verified");
    eventually("admitted model request completed", || {
        engine.journal(session, MAIN).iter().any(|row| row.kind == "run.ended").then_some(())
    })
    .await;
    engine.stop().await;
}

// @scenario skill-inventory-admission@2ad59fecdc6ad2b4
// @scenario skill-loading-boundaries@9145dd8c2013c730
// @proves SW-01 SW-06
#[tokio::test]
async fn skills_are_validated_against_the_request_device_list_and_declared_path_style() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine.post(
        "/sessions/create",
        json!({"request_id":"skill-catalogue", "main_agent_id":MAIN}),
    ).await;
    let session = created["session_id"].as_str().unwrap();
    let model_config = model.model("skill-fixture", "skill-fixture");
    let skill = json!({"name":"inspect", "description":"Read the fixture", "device":"source", "path":"C:\\skills\\inspect"});
    let input = |skills: Value, child_skills: Value| json!({
        "session_id":session, "request_id":"skill-catalogue-message",
        "input":{"kind":"message","text":"Check the configured skill catalogue"},
        "config": {
            "agent":{"model_policy":{"model_id":"skill-fixture"},"tools":[],"skills":skills},
            "models":[model_config],
            "permission":{"preset":"readonly"},
            "devices":{"list":[{"id":"source", "type":"local", "root":"C:\\data", "os":"windows"}]},
            "subagents":[{"name":"helper", "description":"Read an independent fixture", "skills":child_skills}],
        },
    });
    let changed = |field: &str, value: Value| {
        let mut entry = skill.clone();
        entry[field] = value;
        entry
    };
    let mut invalid = vec![
        (input(json!([changed("description", json!(" "))]), Value::Null), "agent.skills[0].description"),
        (input(json!([changed("device", json!("absent"))]), Value::Null), "agent.skills[0].device"),
        (input(json!([changed("path", json!("/posix/inspect"))]), Value::Null), "agent.skills[0].path"),
        (input(json!([skill, skill]), Value::Null), "agent.skills[1].name"),
        (input(json!([]), json!([changed("path", json!("relative"))])), "subagents[0].skills[0].path"),
    ];
    invalid.extend([
        ("name", "agent.skills[0].name"),
        ("device", "agent.skills[0].device"),
        ("path", "agent.skills[0].path"),
    ].map(|(field, location)| {
        let mut entry = skill.clone();
        entry.as_object_mut().unwrap().remove(field).unwrap();
        (input(json!([entry]), Value::Null), location)
    }));
    for (request, field) in invalid {
        let (status, response) = engine.post_response("/sessions/inputs/submit", request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {response}");
        assert_eq!(response["error"]["code"], "INVALID_CONFIG");
        assert!(response["error"]["message"].as_str().unwrap().starts_with(field), "{field}: {response}");
    }
    let receipt = engine.post(
        "/sessions/inputs/submit",
        input(json!([skill]), json!([changed("description", json!("Child-specific fixture"))])),
    ).await;
    assert_eq!(receipt, json!({"request_id":"skill-catalogue-message","status":"accepted"}));
    let turn = model.next().await;
    let wire = turn.request["input"].to_string();
    assert!(wire.contains("Read the fixture"));
    assert!(!wire.contains("Child-specific fixture") && !wire.contains("skills\\\\inspect"));
    turn.finish("Catalogue verified");
    eventually("admitted skill catalogue completed", || {
        engine.journal(session, MAIN).iter().any(|row| row.kind == "run.ended").then_some(())
    }).await;
    engine.stop().await;
}

// @scenario subagent-markdown-inheritance@6540426781383c99
// @proves SW-06
#[tokio::test]
async fn subagent_skills_all_inherits_the_parent_list_filtered_by_devices() {
    let engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut child_peer = Responses::start().await;
    let parent_model = parent_peer.model("parent", "parent");
    let child_model = child_peer.model("child", "child");
    let created = engine.post(
        "/sessions/create",
        json!({"request_id":"skills-all", "main_agent_id":MAIN}),
    ).await;
    let session = created["session_id"].as_str().unwrap();
    let skill = |name: &str, device: &str| json!({
        "name": name, "description": format!("Fixture skill {name}"),
        "device": device, "path": format!("/skills/{name}"),
    });
    let payload = json!({
        "session_id":session, "request_id":"skills-all-message",
        "input":{"kind":"message","text":"Dispatch the helper"},
        "config": {
            "agent":{"model_policy":{"model_id":"parent"},
                "skills":[skill("reachable", "source"), skill("second", "extra")]},
            "models":[parent_model, child_model],
            "permission":{"preset":"readonly"},
            "devices":{"list":[
                {"id":"source", "type":"local", "root":"/data"},
                {"id":"extra", "type":"local", "root":"/extra"},
            ]},
            "subagents":[{"name":"helper", "description":"Inherits skills",
                "model_policy":{"model_id":"child"}, "skills":"all"}],
        },
    });
    let receipt = engine.post("/sessions/inputs/submit", payload).await;
    assert_eq!(receipt, json!({"request_id":"skills-all-message","status":"accepted"}));
    let parent = parent_peer.next().await;
    parent.dispatch("dispatch", &json!({
        "template":"helper", "task_title":"Skills", "task":"Use inherited skills",
    }));
    let parent = parent_peer.next().await;
    parent.finish("Dispatched");
    let child = child_peer.next().await;
    let configured = engine.db.query_row(
        "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id != ?2 LIMIT 1",
        super::params![session, MAIN], |row| row.get::<_, String>(0),
    ).unwrap();
    let config: Value = serde_json::from_str(&configured).unwrap();
    let skills = config["skills"].as_array().cloned().unwrap_or_default();
    // SW-06: "all" inherits the parent's effective list verbatim (both devices declared).
    assert!(skills.iter().any(|item| item["name"] == "reachable"), "{skills:?}");
    assert!(skills.iter().any(|item| item["name"] == "second"), "{skills:?}");
    child.finish("Done");
    engine.stop().await;
}
