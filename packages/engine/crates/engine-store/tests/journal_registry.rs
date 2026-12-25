//! The Journal type registry ships with the Rust engine (J-07, RT-09): the
//! binary carries the authoritative contract verbatim, startup confirms it is
//! valid before any request is accepted, and a registry that is malformed or
//! disagrees with the commit gate's types is refused with a reason. There is no
//! fallback to a development-tree copy or an empty registry.
//!
//! @scenario journal-registry-shipped@a9d1f87a6d472037
//! @proves J-07 RT-09 C-10

use std::fs;

use serde_json::{Value, json};

use anywhere_engine_store::store::{
    RunRowKind,
    journal_registry::{Registry, REGISTRY_JSON, validate, validate_startup},
};

/// The sole authority in the repository (J-07, RT-09).
fn authoritative() -> String {
    fs::read_to_string(format!(
        "{}/../../../../semantic/specs/01-foundation/contracts/journal-types.json",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

/// The shipped contract is the authority, byte for byte (可核对).
#[test]
fn the_shipped_registry_is_the_authority() {
    assert_eq!(REGISTRY_JSON, authoritative());
}

/// Startup validation passes on the shipped contract, and every type the
/// commit gate writes is registered with the scope the gate assigns — the
/// step numbering (C-10) rests on the declared `scope=step`.
#[test]
fn startup_validation_covers_the_commit_gate() {
    validate_startup().unwrap();
    let registry = Registry::parse(REGISTRY_JSON).unwrap();
    for kind in RunRowKind::ALL {
        let entry = registry
            .entry(kind.name())
            .unwrap_or_else(|| panic!("{} must be registered", kind.name()));
        assert_eq!(
            entry.scope,
            kind.scope(),
            "{} must keep the gate's scope",
            kind.name()
        );
    }
}

/// The registry is refused with a reason for every malformed shape the
/// scenario lists: invalid JSON, an empty type list, duplicate names, illegal
/// scopes, commit modes and field declarations, and disagreement with the
/// commit gate.
#[test]
fn illegal_registries_are_refused_with_a_reason() {
    let base: Value = serde_json::from_str(REGISTRY_JSON).unwrap();
    let type_index = |name: &str| {
        base["types"]
            .as_array()
            .unwrap()
            .iter()
            .position(|entry| entry["type"] == json!(name))
            .unwrap()
    };
    let tampered: Vec<(&str, Box<dyn Fn() -> String>, &str)> = vec![
        ("invalid JSON", Box::new(|| "not the registry".to_owned()), "JSON"),
        (
            "empty type list",
            Box::new({
                let mut value = base.clone();
                value["types"] = json!([]);
                move || serde_json::to_string(&value).unwrap()
            }),
            "empty",
        ),
        (
            "duplicate type name",
            Box::new({
                let mut value = base.clone();
                let first = value["types"][0].clone();
                value["types"].as_array_mut().unwrap().push(first);
                move || serde_json::to_string(&value).unwrap()
            }),
            "unique",
        ),
        (
            "illegal scope",
            Box::new({
                let mut value = base.clone();
                let index = type_index("model.call");
                value["types"][index]["scope"] = json!("wave");
                move || serde_json::to_string(&value).unwrap()
            }),
            "scope",
        ),
        (
            "illegal commit mode",
            Box::new({
                let mut value = base.clone();
                let index = type_index("tool.ended");
                value["types"][index]["commit"] = json!({"kind": "eventually"});
                move || serde_json::to_string(&value).unwrap()
            }),
            "commit",
        ),
        (
            "point outside the vocabulary",
            Box::new({
                let mut value = base.clone();
                let index = type_index("run.ended");
                value["types"][index]["commit"] = json!({"kind": "point", "point": "mid_run"});
                move || serde_json::to_string(&value).unwrap()
            }),
            "point",
        ),
        (
            "illegal field declaration",
            Box::new({
                let mut value = base.clone();
                let index = type_index("session.created");
                value["types"][index]["content"]["parent_agent_id"]["type"] = json!("blob");
                move || serde_json::to_string(&value).unwrap()
            }),
            "field",
        ),
        (
            "missing a commit-gate type",
            Box::new({
                let mut value = base.clone();
                let index = type_index("tool.ended");
                value["types"].as_array_mut().unwrap().remove(index);
                move || serde_json::to_string(&value).unwrap()
            }),
            "tool.ended",
        ),
        (
            "step numbering scope disagreement",
            Box::new({
                let mut value = base.clone();
                let index = type_index("step.started");
                value["types"][index]["scope"] = json!("run");
                move || serde_json::to_string(&value).unwrap()
            }),
            "scope",
        ),
        (
            "unknown format version",
            Box::new({
                let mut value = base.clone();
                value["format_version"] = json!(99);
                move || serde_json::to_string(&value).unwrap()
            }),
            "format",
        ),
    ];
    for (name, registry, reason) in tampered {
        let refusal = match validate(&registry()) {
            Ok(()) => panic!("{name} must be refused"),
            Err(cause) => cause,
        };
        assert!(
            refusal.to_lowercase().contains(&reason.to_lowercase()),
            "{name}: the refusal must name the cause: {refusal}"
        );
    }
}
