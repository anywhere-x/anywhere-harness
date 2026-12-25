use serde_json::{Map, Value, json};

/// Express the fixture's Runtime settings as a pending input declaration.
pub(super) fn pending_config(settings: &Map<String, Value>) -> Map<String, Value> {
    let mut declaration = settings.clone();
    let mut agent = declaration
        .remove("agent")
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    for field in ["context", "system_prompt", "tools", "skills", "budget"] {
        if let Some(value) = declaration.remove(field) {
            agent.insert(field.into(), value);
        }
    }
    for (field, name) in [("agent_name", "name"), ("agent_label", "label")] {
        if let Some(value) = declaration.remove(field) {
            agent.insert(name.into(), value);
        }
    }
    if !agent.contains_key("model_policy") {
        let mut model = declaration
            .remove("model")
            .map(|model| model.as_object().expect("fixture model settings").clone())
            .unwrap_or_default();
        let id = model
            .entry("id")
            .or_insert_with(|| json!("fixture-model"))
            .clone();
        model
            .entry("name")
            .or_insert_with(|| json!("fixture-model"));
        model
            .entry("base_url")
            .or_insert_with(|| json!("http://fixture.invalid"));
        match model.get("provider").and_then(Value::as_str) {
            Some("openai") | Some("openai_responses") => {
                model.insert("provider".into(), json!("openai-responses"));
            }
            Some("openai_chat") => {
                model.insert("provider".into(), json!("openai-chat"));
            }
            _ => {}
        }
        declaration.insert("models".into(), json!([model]));
        agent.insert("model_policy".into(), json!({"model_id": id}));
    }
    declaration.insert("agent".into(), Value::Object(agent));
    declaration
}
