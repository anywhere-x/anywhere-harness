//! PM-26/27/28 permission expansion for the main-Agent admission boundary.

use std::collections::BTreeSet;

use serde_json::{Map, Value, json};

use super::config::Permission;

const INVALID: &str = "permission: invalid permission structure";
const DESCRIPTION: &str = "permission.description: explicit nonempty description is required";
const DEFAULT_PRESET: &str = "workspace_default";

type Object = Map<String, Value>;

/// Expand the raw, sealed request field exactly once before it becomes effective.
/// The resulting `preset` and `name` remain independent metadata.
pub(crate) fn normalize_main_permission(config: &mut Value) -> Result<(), &'static str> {
    let config = config.as_object_mut().ok_or(INVALID)?;
    let missing = config.get("permission").is_none_or(Value::is_null);
    let mut raw = if missing {
        Object::from_iter([("preset".into(), json!(DEFAULT_PRESET))])
    } else {
        config["permission"].as_object().cloned().ok_or(INVALID)?
    };
    let preset = raw
        .get("preset")
        .map(|value| {
            let name = value
                .as_str()
                .ok_or("permission.preset: expected a built-in preset name")?;
            Preset::get(name).ok_or("permission.preset: unknown built-in preset")
        })
        .transpose()?;
    if raw.get("name").is_some_and(|name| !name.is_string()) {
        return Err("permission.name: expected a string");
    }
    if raw
        .get("description")
        .is_some_and(|value| value.as_str().is_none_or(str::is_empty))
    {
        return Err(DESCRIPTION);
    }

    let mut changed = false;
    if let Some(preset) = &preset {
        for (field, default) in [("presence", preset.presence), ("attitude", preset.attitude)] {
            let value = raw.entry(field).or_insert_with(|| json!(default));
            changed |= value.as_str() != Some(default);
        }
    }
    let paths = normalize_paths(raw.get("paths"), preset.as_ref().map(|preset| preset.write))?;
    if let Some(preset) = &preset {
        let default = normalize_paths(None, Some(preset.write))?;
        changed |= !same_paths(&paths, &default);
    }
    let paths_of_device = raw
        .get("device_paths")
        .map(|value| value.as_object().ok_or(INVALID))
        .transpose()?;
    if let Some(devices) = paths_of_device {
        for (id, value) in devices {
            if id.is_empty()
                || value.get("write").and_then(|v| v.get("allow")).is_none()
                || value.get("write").and_then(|v| v.get("deny")).is_none()
                || value.get("read").and_then(|v| v.get("deny")).is_none()
            {
                return Err(
                    "permission.device_paths: each device requires complete write and read paths",
                );
            }
            // Also checks that each device-path section has only the declared fields.
            let checked = normalize_paths(Some(value), None)?;
            changed |= !same_paths(&paths, &checked);
        }
    }
    raw.insert("paths".into(), paths);

    if !raw.contains_key("description") {
        let description = preset
            .as_ref()
            .filter(|_| !changed)
            .map(|preset| preset.description)
            .ok_or(DESCRIPTION)?;
        raw.insert("description".into(), json!(description));
    }
    let explicit = raw
        .remove("rules")
        .map(|value| match value {
            Value::Array(rules) => Ok(rules),
            _ => Err("permission.rules: expected an array"),
        })
        .transpose()?
        .unwrap_or_default();
    let mut rules = preset.as_ref().map_or_else(Vec::new, Preset::rules);
    rules.extend(explicit);
    raw.insert("rules".into(), Value::Array(rules));
    if raw.get("attitude").and_then(Value::as_str) == Some("ai_review")
        && raw.get("reviewer").and_then(Value::as_object).is_none()
    {
        return Err("permission.reviewer: required for ai_review");
    }
    let normalized = Value::Object(raw);
    Permission::parse(normalized.clone()).map_err(|_| INVALID)?;
    config.insert("permission".into(), normalized);
    Ok(())
}

fn normalize_paths(
    raw: Option<&Value>,
    default_allow: Option<&[&str]>,
) -> Result<Value, &'static str> {
    let write = axis(raw, "write", &["allow", "deny"])?;
    let read = axis(raw, "read", &["deny"])?;
    let allow = match write.and_then(|map| map.get("allow")) {
        Some(value) => path_list(value)?,
        None => json!(default_allow.ok_or("permission.paths.write.allow: required")?),
    };
    let write_deny = write
        .and_then(|map| map.get("deny"))
        .map(path_list)
        .transpose()?
        .unwrap_or_else(|| json!([]));
    let read_deny = read
        .and_then(|map| map.get("deny"))
        .map(path_list)
        .transpose()?
        .unwrap_or_else(|| json!([]));
    Ok(json!({ "write": { "allow": allow, "deny": write_deny }, "read": { "deny": read_deny } }))
}

fn axis<'a>(
    raw: Option<&'a Value>,
    field: &str,
    allowed: &[&str],
) -> Result<Option<&'a Object>, &'static str> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let raw = raw.as_object().ok_or(INVALID)?;
    if raw
        .keys()
        .any(|key| !matches!(key.as_str(), "read" | "write"))
    {
        return Err(INVALID);
    }
    let Some(value) = raw.get(field) else {
        return Ok(None);
    };
    let axis = value.as_object().ok_or(INVALID)?;
    if axis.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(INVALID);
    }
    Ok(Some(axis))
}

fn path_list(value: &Value) -> Result<Value, &'static str> {
    let values = value.as_array().ok_or(INVALID)?;
    if values.iter().any(|value| {
        value
            .as_str()
            .is_none_or(|path| path.is_empty() || path.contains('\0'))
    }) {
        return Err(INVALID);
    }
    Ok(value.clone())
}

fn same_paths(left: &Value, right: &Value) -> bool {
    fn strings(value: &Value) -> BTreeSet<&str> {
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect()
    }
    [("write", "allow"), ("write", "deny"), ("read", "deny")]
        .into_iter()
        .all(|(axis, key)| strings(&left[axis][key]) == strings(&right[axis][key]))
}

struct Preset {
    presence: &'static str,
    attitude: &'static str,
    write: &'static [&'static str],
    description: &'static str,
    entries: &'static [(&'static str, &'static str)],
}

impl Preset {
    fn get(name: &str) -> Option<Self> {
        const TMP: &[&str] = &["{tmp}"];
        const WORKSPACE: &[&str] = &["{workspace}", "{tmp}"];
        const ALL: &[&str] = &["*"];
        const SUDO: (&str, &str) = ("sudo", "escalated execution requires human confirmation");
        const FORCE: &str = "force-push overwrites remote history and requires human confirmation";
        const DANGER: &[(&str, &str)] =
            &[SUDO, ("git push --force", FORCE), ("git push -f", FORCE)];
        const PIPE: &str = "piping scripts to shell requires human confirmation";
        const OUTBOUND: &[(&str, &str)] = &[
            (
                "git push",
                "pushing code leaves this machine and requires human confirmation",
            ),
            ("git commit", "committing code requires human confirmation"),
            SUDO,
            ("| sh", PIPE),
            ("| bash", PIPE),
        ];
        let (presence, attitude, write, description, entries) = match name {
            "readonly" => (
                "attended",
                "cautious",
                TMP,
                "Reads are allowed. Writes to the target device's reported temporary directory ({tmp}) are allowed. Writes elsewhere require approval.",
                &[][..],
            ),
            "readonly_deny" => (
                "unattended",
                "cautious",
                TMP,
                "Reads are allowed. Writes to the target device's reported temporary directory ({tmp}) are allowed. Writes elsewhere are denied.",
                &[][..],
            ),
            "workspace_default" => (
                "attended",
                "cautious",
                WORKSPACE,
                "execute freely inside all configured workspace roots on the target device; writes outside them need confirmation",
                OUTBOUND,
            ),
            "workspace_auto" => (
                "unattended",
                "cautious",
                WORKSPACE,
                "execute freely inside all configured workspace roots on the target device; writes outside them are denied",
                OUTBOUND,
            ),
            "full_ask" => (
                "attended",
                "cautious",
                ALL,
                "execute freely across the disk; dangerous operations need confirmation",
                DANGER,
            ),
            "full_auto" => (
                "unattended",
                "cautious",
                ALL,
                "execute freely across the disk; dangerous operations denied outright",
                DANGER,
            ),
            "full_access" => (
                "attended",
                "proceed",
                ALL,
                "full access: execute freely across the disk; only operations asked for by name prompt",
                &[][..],
            ),
            "full_access_auto" => (
                "unattended",
                "proceed",
                ALL,
                "full access unattended: execute freely across the disk; operations asked for by name are denied",
                &[][..],
            ),
            _ => return None,
        };
        Some(Self {
            presence,
            attitude,
            write,
            description,
            entries,
        })
    }

    fn rules(&self) -> Vec<Value> {
        self.entries.iter().map(|(text, reason)| json!({
            "tools":"Bash", "agents":"*", "match":{"command_contains":text}, "decision":"ask", "reason":reason,
        })).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // @scenario permission-three-layers@34f647e1b089a953
    // @scenario permission-reference-display@291499e5b5378a28
    #[test]
    // @scenario custom-permission-preset@dabe11a1285e56d2
fn expands_presets_and_keeps_the_display_name_and_explicit_rules() {
        let mut default = json!({});
        normalize_main_permission(&mut default).unwrap();
        assert_eq!(default["permission"]["preset"], DEFAULT_PRESET);
        assert_eq!(
            default["permission"]["paths"]["write"]["allow"],
            json!(["{workspace}", "{tmp}"])
        );
        let mut named = json!({"permission":{"preset":"full_auto", "name":"product label", "rules":[{"tools":"Read", "decision":"deny"}]}});
        normalize_main_permission(&mut named).unwrap();
        let permission = &named["permission"];
        assert_eq!(permission["preset"], "full_auto");
        assert_eq!(permission["name"], "product label");
        assert_eq!(permission["presence"], "unattended");
        assert_eq!(permission["rules"].as_array().unwrap().len(), 4);
        assert_eq!(permission["rules"][0]["tools"], "Bash");
        assert_eq!(
            permission["rules"][3],
            json!({"tools":"Read", "decision":"deny"})
        );
    }

    #[test]
    fn read_only_presets_describe_the_device_temporary_directory_exception() {
        for (preset, outside_writes) in [
            ("readonly", "Writes elsewhere require approval."),
            ("readonly_deny", "Writes elsewhere are denied."),
        ] {
            let mut config = json!({"permission":{"preset":preset}});
            normalize_main_permission(&mut config).unwrap();
            let permission = &config["permission"];
            assert_eq!(permission["paths"]["write"]["allow"], json!(["{tmp}"]));
            let description = permission["description"].as_str().unwrap();
            assert!(description.contains("target device's reported temporary directory ({tmp})"));
            assert!(description.ends_with(outside_writes));
        }
    }

    // @scenario permission-three-layers@34f647e1b089a953
    #[test]
    fn unknown_preset_and_incomplete_custom_or_changed_permission_are_rejected() {
        for (raw, expected) in [
            (
                json!({"preset":"not-a-preset","name":"full_access"}),
                "permission.preset:",
            ),
            (
                json!({"preset":"readonly","attitude":"proceed"}),
                "permission.description:",
            ),
            (
                json!({"name":"full_access"}),
                "permission.paths.write.allow:",
            ),
            (
                json!({"preset":"full_access","paths":{"read":{"allow":["*"]}}}),
                "permission:",
            ),
        ] {
            let mut config = json!({"permission":raw});
            let error = normalize_main_permission(&mut config).unwrap_err();
            assert!(error.starts_with(expected), "{error}");
        }
    }
}
