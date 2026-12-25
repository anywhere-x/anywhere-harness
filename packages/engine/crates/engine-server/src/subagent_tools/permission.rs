//! PM-25: derive from the current effective ceiling and retain the original declaration.

use anywhere_engine_runtime::{execution::ToolAuthorization, run_state::EffectiveConfig};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{NAME, Object};

const INVALID_PARENT: &str = "permission: the effective parent permission is invalid.";
const INVALID_FRAGMENT: &str =
    "permission: the child fragment contains an invalid or unsupported field.";
const DESCRIPTION: &str =
    "permission.description: a changed child path policy requires an explicit description.";
const WRITE_ALLOW: &str = "permission.paths.write.allow: the child scope exceeds the parent scope.";
const DEVICE_WRITE_ALLOW: &str =
    "permission.device_paths: the child write scope exceeds a parent device scope.";

pub(super) fn deny(source: &str, rule: Option<usize>, detail: &str) -> ToolAuthorization {
    let mut basis = Object::from_iter([
        ("source".into(), json!(source)),
        ("decision".into(), json!("denied")),
        ("reason".into(), json!(detail)),
    ]);
    if let Some(index) = rule {
        basis.insert("rule_index".into(), json!(index));
    }
    ToolAuthorization::Deny {
        basis,
        reason: detail.into(),
    }
}

pub(super) fn authorize(config: &EffectiveConfig) -> Result<Object, ToolAuthorization> {
    authorize_read_only(config, NAME)
}

pub(super) fn authorize_read_only(config: &EffectiveConfig, name: &str) -> Result<Object, ToolAuthorization> {
    read_only_with_approval(config, name, |index| deny(
        "rule", Some(index), "This operation requires approval, which is unavailable for this tool.",
    ))
}

pub(super) fn read_only_with_approval(
    config: &EffectiveConfig, name: &str, ask: impl FnOnce(usize) -> ToolAuthorization,
) -> Result<Object, ToolAuthorization> {
    read_only_for_role(config, name, "main", ask)
}

pub(super) fn read_only_for_role(
    config: &EffectiveConfig,
    name: &str,
    role: &str,
    ask: impl FnOnce(usize) -> ToolAuthorization,
) -> Result<Object, ToolAuthorization> {
    let mut basis = Object::from_iter([("decision".into(), json!("allowed"))]);
    match strongest_rule(config, name, role).map_err(|detail| deny("permission", None, detail))? {
        Some((index, Rule::Deny, reason)) => return Err(rule_denial(index, reason)),
        Some((index, Rule::Ask, _)) => return Err(ask(index)),
        Some((index, Rule::Allow, _)) => {
            basis.insert("source".into(), json!("rule"));
            basis.insert("rule_index".into(), json!(index));
        }
        None => {
            basis.insert("source".into(), json!("readonly"));
        }
    }
    Ok(basis)
}

/// A declared denial can be returned before looking up the target. Approval
/// still requires a validated target and remains in the normal decision path.
pub(crate) fn explicit_main_denial(config: &EffectiveConfig, name: &str) -> Option<ToolAuthorization> {
    match strongest_rule(config, name, "main") {
        Ok(Some((index, Rule::Deny, reason))) => Some(rule_denial(index, reason)),
        _ => None,
    }
}

fn rule_denial(index: usize, reason: Option<&str>) -> ToolAuthorization {
    deny(
        "rule",
        Some(index),
        reason.filter(|reason| !reason.is_empty())
            .unwrap_or("A permission rule denies this operation."),
    )
}

fn strongest_rule<'a>(
    config: &'a EffectiveConfig,
    name: &str,
    role: &str,
) -> Result<Option<(usize, Rule, Option<&'a str>)>, &'static str> {
    Ok(rules(parent_permission(config)?)?
        .iter()
        .enumerate()
        .filter_map(|(index, rule)| {
            let selector = rule["agents"].as_str().unwrap_or("*");
            if (selector != "*" && selector != role)
                || !rule["tools"].as_str().is_some_and(|tool| tool == "*" || tool == name)
                || rule.get("match").is_some_and(|value| {
                    !(value.is_null() || value.as_object().is_some_and(Object::is_empty))
                })
            {
                return None;
            }
            // These tools declare no parameter matchers (PM-02).
            let decision = match rule["decision"].as_str()? {
                "allow" => Rule::Allow,
                "ask" => Rule::Ask,
                "deny" => Rule::Deny,
                _ => return None,
            };
            Some((index, decision, rule["reason"].as_str()))
        })
        .max_by_key(|(_, decision, _)| *decision))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Rule {
    Allow,
    Ask,
    Deny,
}

pub(super) fn derive(
    config: &EffectiveConfig,
    raw: Option<&Object>,
) -> Result<Value, &'static str> {
    let parent = parent_permission(config)?;
    let mut permission = parent.clone();
    permission.remove("name");
    let Some(raw) = raw.filter(|fragment| !fragment.is_empty()) else {
        return Ok(Value::Object(permission));
    };
    if raw.keys().any(|key| {
        !matches!(
            key.as_str(),
            "preset" | "name" | "description" | "paths" | "rules"
        )
    }) {
        return Err(INVALID_FRAGMENT);
    }
    for field in ["preset", "name", "description"] {
        if let Some(value) = raw.get(field) {
            if !value.is_string()
                || (field == "description" && value.as_str().is_some_and(str::is_empty))
            {
                return Err(INVALID_FRAGMENT);
            }
        }
    }
    if let Some(rules) = raw.get("rules") {
        validate_child_rules(rules)?;
    }
    // The existing request normalizer owns the preset table and PM-27. Feed it
    // only this original preset declaration, never the already expanded parent.
    let mut expanded = json!({"permission":raw});
    let child = if raw.contains_key("preset") {
        crate::device_tools::normalize_main_permission(&mut expanded)?;
        expanded["permission"].as_object().ok_or(INVALID_FRAGMENT)?
    } else {
        raw
    };
    if raw.keys().any(|key| key != "name") {
        permission.remove("preset");
    }
    for key in ["preset", "name", "description"] {
        if let Some(value) = child.get(key) {
            permission.insert(key.into(), value.clone());
        }
    }
    if let Some(paths) = child.get("paths") {
        let patch = PathPatch::deserialize(paths).map_err(|_| INVALID_FRAGMENT)?;
        patch.validate()?;
        let (merged, changed) = patch.merge(&parent["paths"], WRITE_ALLOW)?;
        permission.insert("paths".into(), merged);
        let mut any_changed = changed;
        if let Some(scoped) = parent.get("device_paths") {
            let scoped = scoped.as_object().ok_or(INVALID_PARENT)?;
            let mut updated = Object::new();
            for (id, paths) in scoped {
                let (merged, changed) = patch.merge(paths, DEVICE_WRITE_ALLOW)?;
                any_changed |= changed;
                updated.insert(id.clone(), merged);
            }
            permission.insert("device_paths".into(), Value::Object(updated));
        }
        if any_changed && !child.contains_key("description") {
            return Err(DESCRIPTION);
        }
    }
    if let Some(extra) = child.get("rules") {
        let mut effective = rules(parent)?.to_vec();
        effective.extend(extra.as_array().ok_or(INVALID_FRAGMENT)?.iter().cloned());
        permission.insert("rules".into(), Value::Array(effective));
    }
    // `presence`, `attitude`, and `reviewer` keep the parent's normalized values.
    Ok(Value::Object(permission))
}

fn parent_permission(config: &EffectiveConfig) -> Result<&Object, &'static str> {
    config
        .value
        .get("permission")
        .and_then(Value::as_object)
        .ok_or(INVALID_PARENT)
}

fn rules(permission: &Object) -> Result<&[Value], &'static str> {
    permission
        .get("rules")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(INVALID_PARENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildRule {
    tools: String,
    agents: Option<String>,
    decision: String,
    #[serde(rename = "match")]
    patterns: Option<std::collections::BTreeMap<String, String>>,
    reason: Option<String>,
}

fn validate_child_rules(raw: &Value) -> Result<(), &'static str> {
    let rules = Vec::<ChildRule>::deserialize(raw).map_err(|_| INVALID_FRAGMENT)?;
    for rule in rules {
        if !matches!(rule.decision.as_str(), "deny" | "ask") {
            return Err("permission.rules: child rules may declare only deny or ask.");
        }
        if rule.tools.is_empty()
            || (rule.tools != "*" && rule.tools.contains('*'))
            || rule
                .agents
                .as_deref()
                .is_some_and(|role| !matches!(role, "*" | "main" | "subagent"))
            || rule.patterns.is_some_and(|patterns| {
                patterns.into_iter().any(|(key, value)| {
                    key.is_empty() || value.len() > 4_096 || value.contains('\0')
                })
            })
            || rule
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains('\0'))
        {
            return Err(INVALID_FRAGMENT);
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PathPatch {
    read: Option<ReadPatch>,
    write: Option<WritePatch>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadPatch {
    deny: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WritePatch {
    allow: Option<Vec<String>>,
    deny: Option<Vec<String>>,
}

impl PathPatch {
    fn validate(&self) -> Result<(), &'static str> {
        let (allow, write_deny, read_deny) = self.parts();
        if [allow, write_deny, read_deny]
            .into_iter()
            .flatten()
            .flatten()
            .any(|path| path.is_empty() || path.len() > 4_096 || path.contains('\0'))
        {
            return Err(INVALID_FRAGMENT);
        }
        Ok(())
    }

    fn parts(&self) -> (Option<&[String]>, Option<&[String]>, Option<&[String]>) {
        (
            self.write.as_ref().and_then(|write| write.allow.as_deref()),
            self.write.as_ref().and_then(|write| write.deny.as_deref()),
            self.read.as_ref().and_then(|read| read.deny.as_deref()),
        )
    }

    fn merge(&self, parent: &Value, error: &'static str) -> Result<(Value, bool), &'static str> {
        let (allow, write_deny, read_deny) = self.parts();
        let effective_allow = parent["write"]["allow"].as_array().ok_or(INVALID_PARENT)?;
        let effective_write_deny = parent["write"]["deny"].as_array().ok_or(INVALID_PARENT)?;
        let effective_read_deny = parent["read"]["deny"].as_array().ok_or(INVALID_PARENT)?;
        let allow = match allow {
            Some(child) => {
                if !child.iter().all(|entry| {
                    effective_allow
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|root| covers(root, entry))
                }) {
                    return Err(error);
                }
                child.iter().map(|path| json!(path)).collect()
            }
            None => effective_allow.clone(),
        };
        let write_deny = union(effective_write_deny, write_deny.unwrap_or_default());
        let read_deny = union(effective_read_deny, read_deny.unwrap_or_default());
        let changed = !same_set(effective_allow, &allow)
            || !same_set(effective_write_deny, &write_deny)
            || !same_set(effective_read_deny, &read_deny);
        Ok((
            json!({"write":{"allow":allow,"deny":write_deny},"read":{"deny":read_deny}}),
            changed,
        ))
    }
}

fn union(parent: &[Value], additions: &[String]) -> Vec<Value> {
    let mut values = parent.to_vec();
    for path in additions {
        if !values.iter().any(|value| value == path) {
            values.push(json!(path));
        }
    }
    values
}

fn same_set(a: &[Value], b: &[Value]) -> bool {
    a.iter().all(|value| b.contains(value)) && b.iter().all(|value| a.contains(value))
}

/// Prove containment in path syntax, before Device placeholders are resolved.
/// Non-identical globs are covered only by a literal directory or the full scope.
fn covers(parent: &str, child: &str) -> bool {
    if parent == "*" || parent == child {
        return true;
    }
    if parent.contains(['*', '?'])
        || child == "*"
        || child.split(['/', '\\']).any(|part| part == "..")
    {
        return false;
    }
    if windows_absolute(parent) || windows_absolute(child) {
        // Slash-form UNC paths can also be absolute on a POSIX Device. Require
        // the case-sensitive prefix there as well as a real Windows root.
        if !windows_absolute(parent)
            || !windows_absolute(child)
            || (child.starts_with('/') && !literal_prefix(parent, child))
        {
            return false;
        }
        let parent = parent.replace('\\', "/").to_lowercase();
        let child = child.replace('\\', "/").to_lowercase();
        return complete_windows_root(&parent) && literal_prefix(&parent, &child);
    }
    if parent.contains('\\') || child.contains('\\') {
        return false;
    }
    let anchor = parent.split('/').next().unwrap_or_default();
    (parent.starts_with('/') || (anchor.starts_with('{') && anchor.ends_with('}')))
        && literal_prefix(parent, child)
}

fn literal_prefix(parent: &str, child: &str) -> bool {
    child
        .strip_prefix(parent.trim_end_matches('/'))
        .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/'))
}

fn windows_absolute(path: &str) -> bool {
    let bytes = path.as_bytes();
    matches!(bytes, [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic())
        || matches!(bytes, [b'/' | b'\\', b'/' | b'\\', ..])
}

fn complete_windows_root(path: &str) -> bool {
    let Some(unc) = path.strip_prefix("//") else {
        return true;
    };
    let mut parts = unc.split('/');
    [parts.next(), parts.next()]
        .into_iter()
        .all(|part| part.is_some_and(|part| !part.is_empty() && !part.ends_with(['.', ' '])))
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU64, sync::Arc};

    use super::*;

    fn parent(raw: Value) -> EffectiveConfig {
        let mut config = json!({"permission":raw});
        crate::device_tools::normalize_main_permission(&mut config).unwrap();
        EffectiveConfig {
            source_seq: NonZeroU64::MIN,
            value: Arc::new(config.as_object().unwrap().clone()),
        }
    }

    // @scenario permission-three-layers@7dbe04e237d2e41f
    // @scenario permission-reference-display@72c5ddb90500d882
    #[test]
    fn declared_child_write_axis_must_fit_all_parent_device_scopes() {
        let parent = parent(json!({
            "preset":"workspace_default","description":"Parent policy",
            "device_paths":{"other":{"write":{"allow":["{tmp}"],"deny":["{tmp}/restricted"]},"read":{"deny":[]}}}
        }));
        let restricted = json!({"preset":"readonly_deny","name":"Review"});
        let result = derive(&parent, restricted.as_object()).unwrap();
        assert_eq!(result["name"], "Review");
        assert_eq!(result["preset"], "readonly_deny");
        assert_eq!(result["presence"], "attended");
        assert_eq!(result["rules"], parent.value["permission"]["rules"]);
        assert_eq!(
            result["device_paths"]["other"]["write"],
            json!({"allow":["{tmp}"],"deny":["{tmp}/restricted"]})
        );
        let device_widening =
            json!({"paths":{"write":{"allow":["{workspace}/src"]}},"description":"Only src"});
        assert_eq!(
            derive(&parent, device_widening.as_object()),
            Err(DEVICE_WRITE_ALLOW)
        );
        let global_widening = json!({"preset":"full_access"});
        assert_eq!(
            derive(&parent, global_widening.as_object()),
            Err(WRITE_ALLOW)
        );
        let custom_allow = json!({"rules":[{"tools":"Write","decision":"allow"}]});
        assert_eq!(
            derive(&parent, custom_allow.as_object()),
            Err("permission.rules: child rules may declare only deny or ask.")
        );
    }

    #[test]
    fn a_directory_prefix_does_not_grant_siblings_or_escaping_paths() {
        assert!(covers("{workspace}", "{workspace}/src"));
        assert!(!covers("{workspace}", "{workspace}-old"));
        assert!(!covers("{workspace}", "{workspace}/../outside"));
        assert!(!covers("{workspace}", "{workspace}\\outside"));
        assert!(covers(r"C:\Projects", r"c:\PROJECTS\src"));
        assert!(!covers("/project/*", "/project/*/new"));
        assert!(!covers("/", "//server/share/work"));
        assert!(!covers("//server", "//server/share/work"));
        assert!(!covers("//SERVER/share", "//server/share/work"));
        assert!(covers("//server/share", "//server/share/work"));
        assert!(covers(r"\\SERVER\SHARE", r"\\server\share\work"));
    }
}
