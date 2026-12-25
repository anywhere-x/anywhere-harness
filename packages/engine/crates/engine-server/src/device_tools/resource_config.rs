//! Resolve the location fields on session submission. Internal execution
//! facts retain the Device reference and native path they use independently.
use serde_json::{Map, Value, json};

use super::{
    asset_source::{AssetSource, device_path},
    config::valid_asset_segment,
};

pub(crate) fn resolve(config: &mut Value, complete: bool) -> Result<(), String> {
    let devices = config
        .pointer("/devices/list")
        .and_then(Value::as_array)
        .map(|devices| {
            devices
                .iter()
                .filter_map(|device| {
                    Some((
                        device["id"].as_str()?.to_owned(),
                        device["os"].as_str().map(str::to_owned),
                    ))
                })
                .collect::<Vec<_>>()
        });
    let validate_device = |reference: &str| {
        if !complete && devices.is_none() {
            return Ok(None);
        }
        let mut matches = devices.iter().flatten().filter(|(id, _)| id == reference);
        matches
            .next()
            .filter(|_| matches.next().is_none())
            .map(|(_, os)| os.as_deref())
            .ok_or("expected a unique device in devices.list")
    };
    let location = |value: &Value| {
        let AssetSource::Device(file) = value
            .as_str()
            .and_then(AssetSource::parse)
            .ok_or("expected a valid file URI")?
        else {
            return Err("expected a valid file URI");
        };
        let os = validate_device(&file.device)?;
        let path =
            device_path(&file, os).ok_or("expected an absolute path on the declared device")?;
        Ok((file.device, path))
    };
    if let Some(workspaces) = config
        .pointer_mut("/workspaces/list")
        .and_then(Value::as_array_mut)
    {
        for (index, entry) in workspaces.iter_mut().enumerate() {
            let Some(fields) = entry.as_object_mut() else {
                continue;
            };
            let Some(uri) = fields.get("root_uri") else {
                continue;
            };
            if fields.contains_key("device") || fields.contains_key("path") {
                return Err(format!(
                    "workspaces.list[{index}].root_uri: conflicting location fields"
                ));
            }
            let (device, path) = location(uri)
                .map_err(|error| format!("workspaces.list[{index}].root_uri: {error}"))?;
            fields.remove("root_uri");
            fields.insert("device".into(), json!(device));
            fields.insert("path".into(), json!(path));
        }
    }
    let resolve_skills = |value: &mut Value, field: &str| -> Result<(), String> {
        if let Some(skills) = value.get_mut("skills").and_then(Value::as_array_mut) {
            for (index, skill) in skills.iter_mut().enumerate() {
                let Some(fields) = skill.as_object_mut() else {
                    continue;
                };
                if fields.contains_key("source_uri") {
                    resolve_source(fields, &location)
                        .map_err(|e| format!("{field}[{index}].source_uri: {e}"))?;
                }
            }
        }
        Ok(())
    };
    if let Some(agent) = config.get_mut("agent") {
        resolve_skills(agent, "agent.skills")?;
    }
    if let Some(subagents) = config.get_mut("subagents").and_then(Value::as_array_mut) {
        for (index, subagent) in subagents.iter_mut().enumerate() {
            resolve_skills(subagent, &format!("subagents[{index}].skills"))?;
        }
    }
    if let Some(mcps) = config.get_mut("mcps").and_then(Value::as_array_mut) {
        for (index, mcp) in mcps.iter_mut().enumerate() {
            let Some(fields) = mcp.as_object_mut() else {
                continue;
            };
            let field = |key, error| format!("mcps[{index}].{key}: {error}");
            let is_http = fields.get("transport").and_then(Value::as_str) == Some("http");
            if let Some(device) = fields.get("connect_from_device") {
                if !is_http || fields.contains_key("device") {
                    return Err(field(
                        "connect_from_device",
                        "expected only on an HTTP source without another device field",
                    ));
                }
                if !device.as_str().is_some_and(|id| !id.trim().is_empty()) {
                    return Err(field("connect_from_device", "expected a device reference"));
                }
                let original = fields.remove("connect_from_device").expect("present");
                fields.insert("device".into(), original);
            }
            if let Some(uri) = fields.get("source_uri") {
                if fields.get("transport").and_then(Value::as_str) != Some("stdio")
                    || fields.contains_key("cwd")
                    || fields.contains_key("package")
                    || fields.contains_key("url")
                    || fields.contains_key("device")
                {
                    return Err(field(
                        "source_uri",
                        "expected a STDIO source without cwd or another source",
                    ));
                }
                let name = fields
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| valid_asset_segment(name))
                    .ok_or_else(|| field("name", "expected one asset name segment"))?;
                let mut package = Map::from_iter([
                    ("name".into(), json!(name)),
                    ("source_uri".into(), uri.clone()),
                ]);
                resolve_source(&mut package, &location).map_err(|e| field("source_uri", e))?;
                if let Some(version) = fields.remove("version") {
                    if !version.is_null() && !version.as_str().is_some_and(valid_asset_segment) {
                        return Err(field("version", "expected one version segment or null"));
                    }
                    package.insert("version".into(), version);
                }
                fields.remove("source_uri");
                fields.insert("package".into(), Value::Object(package));
            } else if fields.contains_key("version") {
                return Err(field("version", "expected source_uri"));
            }
        }
    }
    Ok(())
}

fn resolve_source(
    fields: &mut Map<String, Value>,
    location: impl FnOnce(&Value) -> Result<(String, String), &'static str>,
) -> Result<(), &'static str> {
    if fields.contains_key("device") || fields.contains_key("path") {
        return Err("conflicting source fields");
    }
    let uri = fields.get("source_uri").ok_or("expected source_uri")?;
    match uri.as_str().and_then(AssetSource::parse) {
        Some(AssetSource::Device(_)) => {
            let (device, path) = location(uri)?;
            fields.remove("source_uri");
            fields.insert("device".into(), json!(device));
            fields.insert("path".into(), json!(path));
        }
        Some(AssetSource::Http(_)) => (),
        None => return Err("expected a file URI or HTTP(S) ZIP URL"),
    }
    Ok(())
}
