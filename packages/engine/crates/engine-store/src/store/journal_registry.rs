//! The Journal type registry (J-07): the machine contract the commit gate runs
//! on. The sole authority is
//! `semantic/specs/01-foundation/contracts/journal-types.json`; the shipped
//! binary carries that file verbatim and confirms it is valid before accepting
//! any request. A missing, unreadable, malformed or structurally incomplete
//! registry refuses startup with a reason — there is no fallback to a
//! development-tree copy and no empty registry.

use std::collections::BTreeSet;

use serde_json::Value;

use super::RunRowKind;

/// The authoritative registry, compiled into this binary (RT-09). The build
/// fails without the authority, so a shipped engine cannot lack the contract.
pub const REGISTRY_JSON: &str =
    include_str!("../../../../../../semantic/specs/01-foundation/contracts/journal-types.json");

/// The one registry format this engine knows. A later format may declare
/// content structures this binary would misread.
const KNOWN_FORMAT_VERSION: u64 = 1;

/// One registered Journal type: the scope the commit gate stamps and the
/// declared content fields.
pub struct Registry {
    names: BTreeSet<String>,
    scopes: std::collections::BTreeMap<String, String>,
}

impl Registry {
    /// Parse and fully validate a registry text (J-07): non-empty, unique type
    /// names, and complete, legal scope, commit-mode and field declarations.
    pub fn parse(text: &str) -> Result<Self, String> {
        let registry: Value = serde_json::from_str(text)
            .map_err(|error| format!("the Journal type registry is not valid JSON: {error}"))?;
        let object = registry
            .as_object()
            .ok_or("the Journal type registry is not a JSON object")?;
        let version = object
            .get("format_version")
            .and_then(Value::as_u64)
            .ok_or("the Journal type registry has no integer format_version")?;
        if version != KNOWN_FORMAT_VERSION {
            return Err(format!(
                "the Journal type registry declares format version {version}; this engine knows version {KNOWN_FORMAT_VERSION}"
            ));
        }
        let vocab = object
            .get("vocab")
            .and_then(Value::as_object)
            .ok_or("the Journal type registry has no vocabulary")?;
        let vocabulary = |name: &str| -> Result<BTreeSet<&str>, String> {
            vocab
                .get(name)
                .and_then(Value::as_object)
                .filter(|values| !values.is_empty())
                .map(|values| values.keys().map(String::as_str).collect())
                .ok_or_else(|| format!("the Journal type registry vocabulary has no {name} values"))
        };
        let scopes = vocabulary("scope")?;
        let commits = vocabulary("commit")?;
        let points = vocabulary("commit_points")?;
        let writes = vocabulary("write")?;
        let field_types = vocabulary("field_types")?;
        let types = object
            .get("types")
            .and_then(Value::as_array)
            .filter(|types| !types.is_empty())
            .ok_or("the Journal type registry has an empty type list")?;
        let mut names = BTreeSet::new();
        let mut entries = std::collections::BTreeMap::new();
        for entry in types {
            let entry = entry
                .as_object()
                .ok_or("a Journal type entry is not an object")?;
            let name = entry
                .get("type")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .ok_or("a Journal type entry has no type name")?;
            if !names.insert(name.to_owned()) {
                return Err(format!("the Journal type name {name} is not unique"));
            }
            let scope = entry
                .get("scope")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("the Journal type {name} declares no scope"))?;
            if !scopes.contains(scope) {
                return Err(format!(
                    "the Journal type {name} declares the illegal scope {scope}"
                ));
            }
            let write = entry
                .get("write")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("the Journal type {name} declares no write mode"))?;
            if !writes.contains(write) {
                return Err(format!(
                    "the Journal type {name} declares the illegal write mode {write}"
                ));
            }
            validate_commit(name, entry, &commits, &points)?;
            let content = entry
                .get("content")
                .and_then(Value::as_object)
                .ok_or_else(|| format!("the Journal type {name} declares no content fields"))?;
            for (field, declaration) in content {
                let kind = declaration
                    .get("type")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        format!("the field {field} of the Journal type {name} declares no type")
                    })?;
                if !field_types.contains(kind) {
                    return Err(format!(
                        "the field {field} of the Journal type {name} declares the illegal type {kind}"
                    ));
                }
            }
            entries.insert(name.to_owned(), scope.to_owned());
        }
        Ok(Self {
            names,
            scopes: entries,
        })
    }

    /// One registered type by name.
    pub fn entry(&self, name: &str) -> Option<RegistryEntry<'_>> {
        self.names.contains(name).then(|| RegistryEntry {
            scope: self
                .scopes
                .get(name)
                .map(String::as_str)
                .unwrap_or_default(),
        })
    }
}

/// The view of one registered type the commit gate consumes.
pub struct RegistryEntry<'a> {
    /// The declared scope: `agent`, `run` or `step`.
    pub scope: &'a str,
}

/// Validate the commit declaration of one type against the vocabulary.
fn validate_commit(
    name: &str,
    entry: &serde_json::Map<String, Value>,
    commits: &BTreeSet<&str>,
    points: &BTreeSet<&str>,
) -> Result<(), String> {
    let commit = entry
        .get("commit")
        .and_then(Value::as_object)
        .ok_or_else(|| format!("the Journal type {name} declares no commit mode"))?;
    let kind = commit
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("the Journal type {name} declares no commit kind"))?;
    if !commits.contains(kind) {
        return Err(format!(
            "the Journal type {name} declares the illegal commit kind {kind}"
        ));
    }
    match kind {
        "point" => {
            let point = commit.get("point").and_then(Value::as_str).ok_or_else(|| {
                format!("the Journal type {name} commits at a point but names none")
            })?;
            if !points.contains(point) {
                return Err(format!(
                    "the Journal type {name} commits at the unknown point {point}"
                ));
            }
        }
        "follow" | "with" => {
            let reference = if kind == "follow" { "until" } else { "of" };
            if commit
                .get(reference)
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                return Err(format!(
                    "the Journal type {name} declares the commit kind {kind} without {reference}"
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

/// Validate any registry text against the same rules as startup (tests and
/// delivery checks use this entry).
pub fn validate(text: &str) -> Result<(), String> {
    let registry = Registry::parse(text)?;
    for kind in RunRowKind::ALL {
        let entry = registry.entry(kind.name()).ok_or_else(|| {
            format!(
                "the commit gate writes {} but the Journal type registry does not declare it",
                kind.name()
            )
        })?;
        if entry.scope != kind.scope() {
            return Err(format!(
                "the commit gate stamps {} as scope={} but the Journal type registry declares scope={}",
                kind.name(),
                kind.scope(),
                entry.scope
            ));
        }
    }
    Ok(())
}

/// Confirm the shipped registry is valid before the engine accepts requests
/// (J-07). Refusing here refuses startup: the caller reports the reason and
/// exits before the HTTP listener is bound.
pub fn validate_startup() -> Result<(), String> {
    validate(REGISTRY_JSON)
}
