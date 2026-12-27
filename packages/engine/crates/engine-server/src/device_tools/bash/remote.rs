//! Bash-specific projection of the authenticated Device protocol capabilities receipt.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use super::super::{
    Failure,
    config::Paths,
    http::{Connected, Sandbox},
    paths::{DeviceOs, Pattern},
};

#[derive(Clone, Serialize)]
pub(in crate::device_tools) struct Claims {
    shell: String,
    shell_syntax: String,
    sandbox: Sandbox,
    sandbox_features: Option<Features>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Features {
    read_deny: bool,
    write_deny: bool,
    multiple_write_roots: bool,
    enforcement: Enforcement,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Enforcement {
    Full,
    Partial,
}

impl Features {
    fn windows_write_only(&self) -> bool {
        !self.read_deny && !self.write_deny && self.multiple_write_roots && self.enforcement == Enforcement::Partial
    }
}

impl Claims {
    pub(in crate::device_tools) fn interpreter(&self) -> (&str, &str) {
        (&self.shell, &self.shell_syntax)
    }
    pub(super) fn windows_write_only(&self) -> bool {
        matches!(self.sandbox, Sandbox::WindowsAclWrite)
            && self.sandbox_features.as_ref().is_some_and(Features::windows_write_only)
    }

    pub(in crate::device_tools) fn read(facts: &Value, os: DeviceOs) -> Result<Self, &'static str> {
        // The producer owns both the interpreter and enforcement claims.
        let checked = |key| {
            facts
                .get(key)
                .and_then(Value::as_str)
                .filter(|text| {
                    !text.trim().is_empty()
                        && text.len() <= 4096
                        && !text.chars().any(char::is_control)
                })
                .ok_or("DEVICE_PROTOCOL_VIOLATION")
        };
        if facts.get("shell").and_then(Value::as_str) == Some("") {
            return Err("DEVICE_UNSUPPORTED");
        }
        let shell = checked("shell")?;
        let shell_syntax = checked("shell_syntax")?;
        let sandbox = facts
            .get("sandbox")
            .and_then(|value| Sandbox::deserialize(value).ok())
            .ok_or("DEVICE_PROTOCOL_VIOLATION")?;
        let sandbox_features = facts
            .get("sandbox_features")
            .map(Features::deserialize)
            .transpose()
            .map_err(|_| "DEVICE_PROTOCOL_VIOLATION")?;
        if matches!(sandbox, Sandbox::WindowsAclWrite)
            && (os != DeviceOs::Windows || !sandbox_features.as_ref().is_some_and(Features::windows_write_only))
        {
            return Err("DEVICE_PROTOCOL_VIOLATION");
        }
        Ok(Self {
            shell: shell.into(),
            shell_syntax: shell_syntax.into(),
            sandbox,
            sandbox_features,
        })
    }

    pub(super) fn windows_features(&self) -> Option<Value> {
        self.windows_write_only().then(|| json!(self.sandbox_features.as_ref().unwrap()))
    }

    pub(super) fn sandbox(&self) -> &'static str {
        match self.sandbox {
            Sandbox::Seatbelt => "seatbelt",
            Sandbox::Bubblewrap => "bubblewrap",
            Sandbox::WindowsAclWrite => "windows-acl-write",
            Sandbox::None => "none",
        }
    }
}

pub(super) fn capabilities(device: &Connected) -> Result<&Claims, Failure> {
    device.remote_shell().map_err(|code| Failure {
        code: Some(code),
        ..Failure::new(
            "device_binding",
            "Bash requires verified Shell and process capabilities on the active Device.",
        )
    })
}

pub(super) fn policy(
    device: &Connected,
    paths: &Paths,
    // Every configured workspace root on the selected Device. The active
    // workspace's historical cwd is used only for the default location.
    workspace_roots: &[String],
    escape: bool,
) -> Result<(Value, &'static str), Failure> {
    let os = device.os();
    let wildcard = paths.write.allow.iter().any(|root| root == "*");
    let bounded = !wildcard || !paths.write.deny.is_empty() || !paths.read.deny.is_empty();
    if !bounded {
        return Ok((
            json!({"apply_sandbox":false, "outside_sandbox":false}),
            "no_boundary",
        ));
    }
    // The Device interprets the requested strategy and reports whether it can run.
    let places = device.directories.clone();
    let writable = if escape {
        Vec::new()
    } else if wildcard {
        vec!["/".into()]
    } else {
        concrete_paths(&paths.write.allow, os, &places, workspace_roots, false)?
    };
    let mut write_denied = concrete_paths(&paths.write.deny, os, &places, workspace_roots, true)?;
    let mut read_denied = concrete_paths(&paths.read.deny, os, &places, workspace_roots, true)?;
    for paths in [&mut read_denied, &mut write_denied] {
        paths.sort_unstable();
        paths.dedup();
    }
    Ok((
        json!({"apply_sandbox":true, "outside_sandbox":escape,
        "sandbox_paths":{"writable":writable,"write_denied":write_denied,"read_denied":read_denied}}),
        if escape {
            "sandbox_escape"
        } else {
            "sandbox_inside"
        },
    ))
}

pub(super) fn concrete_paths(
    configured: &[String],
    os: DeviceOs,
    places: &BTreeMap<String, String>,
    workspace_roots: &[String],
    deny: bool,
) -> Result<Vec<String>, Failure> {
    const LOCATIONS: &[&str] = &[
        "home",
        "tmp",
        "downloads",
        "desktop",
        "documents",
        "pictures",
        "music",
        "movies",
    ];
    let mut result = BTreeSet::new();
    for line in configured {
        let missing = LOCATIONS
            .iter()
            .any(|place| line.contains(&format!("{{{place}}}")) && !places.contains_key(*place));
        if missing && !deny {
            continue;
        }
        if line.contains("{workspace}") {
            if workspace_roots.is_empty() {
                if deny {
                    return Err(Failure::new(
                        "command",
                        "The selected Device has no declared workspace root for this sandbox deny path.",
                    ));
                }
                continue;
            }
            for root in workspace_roots {
                let root = os.absolute(root).ok_or_else(|| Failure::new(
                    "command",
                    "The selected Device has an invalid absolute workspace root.",
                ))?;
                let mut scoped_places = places.clone();
                scoped_places.insert("workspace".into(), root);
                let Some(Pattern::Literal(resolved)) = Pattern::authored(line, os, &scoped_places) else {
                    return Err(Failure::new(
                        "command",
                        "The Device cannot enforce a declared Bash sandbox path.",
                    ));
                };
                result.insert(resolved);
            }
            continue;
        }
        let Some(Pattern::Literal(resolved)) = Pattern::authored(line, os, places) else {
            return Err(Failure::new(
                "command",
                "The Device cannot enforce a declared Bash sandbox path.",
            ));
        };
        result.insert(resolved);
    }
    Ok(result.into_iter().collect())
}
