//! Validate the supported inline JSON Schema vocabulary before dispatch.
//! Unsupported assertions reject discovery rather than silently weakening a schema.
//!
//! The dialect is a producer declaration (TL-31): the root `$schema` selects
//! Draft 2020-12 (the default when absent) or Draft 07, and nothing else. The
//! two dialects disagree on tuple `items`, `additionalItems`, `$ref` siblings
//! and the local-definition container, so both the discovery gate and the
//! dispatch walk carry the dialect explicitly instead of guessing per keyword.

use serde_json::{Map, Value};

const MAX_DEPTH: usize = 48;
const MAX_SCHEMA_BYTES: usize = 64 * 1024;

/// The supported JSON Schema dialects. A schema is interpreted under exactly
/// one of them for its whole tree; nested `$schema` must repeat the root.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Dialect {
    Draft2020_12,
    Draft07,
}

impl Dialect {
    /// The root declaration decides. Absent means the MCP default (2020-12);
    /// any other value — including a non-string — is not a supported dialect.
    fn declared(root: &Value) -> Option<Self> {
        match root.as_object()?.get("$schema") {
            None => Some(Self::Draft2020_12),
            Some(Value::String(name)) => match name.trim_end_matches('#') {
                "https://json-schema.org/draft/2020-12/schema" => Some(Self::Draft2020_12),
                "http://json-schema.org/draft-07/schema" => Some(Self::Draft07),
                _ => None,
            },
            Some(_) => None,
        }
    }

    fn uri(self) -> &'static str {
        match self {
            Self::Draft2020_12 => "https://json-schema.org/draft/2020-12/schema",
            Self::Draft07 => "http://json-schema.org/draft-07/schema",
        }
    }
}

pub(super) fn supported(root: &Value) -> bool {
    serde_json::to_vec(root).is_ok_and(|encoded| encoded.len() <= MAX_SCHEMA_BYTES)
        && Dialect::declared(root).is_some_and(|dialect| {
            // Upstreams may place the `$defs` container inside a subschema
            // while `$ref` pointers stay root-absolute (TL-31: references
            // provided alongside the schema, resolution closed within the
            // document). Hoist nested containers to the root copy before
            // checking so those pointers resolve; nothing outside the
            // document becomes reachable.
            let container = if dialect == Dialect::Draft2020_12 { "$defs" } else { "definitions" };
            let hoisted = hoist_definitions(root, container);
            let document = hoisted.as_ref().unwrap_or(root);
            check_shape(document, document, dialect, 0)
        })
}

/// Merge every nested `$defs` (2020-12) or `definitions` (Draft 07) container
/// into the root-level container of the same name. Returns None when there is
/// nothing to hoist.
fn hoist_definitions(root: &Value, container: &str) -> Option<Value> {
    let mut merged: Map<String, Value> = Map::new();
    collect_definitions(root, container, &mut merged, 0)?;
    let mut document = root.clone();
    let fields = document.as_object_mut()?;
    let target = match fields.get_mut(container) {
        Some(Value::Object(existing)) => existing,
        _ => {
            fields.insert(container.to_owned(), Value::Object(Map::new()));
            fields
                .get_mut(container)
                .and_then(|value| value.as_object_mut())?
        }
    };
    for (name, value) in merged {
        target.insert(name, value);
    }
    Some(document)
}

fn collect_definitions(schema: &Value, container: &str, merged: &mut Map<String, Value>, depth: usize) -> Option<()> {
    if depth > MAX_DEPTH || !schema.is_object() {
        return None;
    }
    let mut found = false;
    for (key, value) in schema.as_object()? {
        if key.as_str() == container && value.is_object() {
            for (name, definition) in value.as_object()? {
                merged.insert(name.to_owned(), definition.clone());
            }
            found = true;
            continue;
        }
        if matches!(key.as_str(), "properties" | "items" | "additionalProperties" | "not"
            | "allOf" | "anyOf" | "oneOf" | "prefixItems" | "additionalItems")
        {
            let children: Vec<&Value> = match value {
                Value::Array(items) => items.iter().collect(),
                Value::Object(fields) => fields.values().collect(),
                other => vec![other],
            };
            for child in children {
                if collect_definitions(child, container, merged, depth + 1).is_some() {
                    found = true;
                }
            }
        }
    }
    found.then_some(())
}

pub(super) const STDIO_DEVICE_ARG: &str = "$device_id";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StdioSchemaError {
    ReservedParameter,
    UnsupportedSchema,
}

impl std::fmt::Display for StdioSchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReservedParameter => write!(f, "STDIO input schema declares reserved top-level parameter {STDIO_DEVICE_ARG}"),
            Self::UnsupportedSchema => f.write_str("STDIO input schema cannot be projected"),
        }
    }
}

/// A reference or an applicator branch evaluates the same argument object.
/// Properties, additional properties, and array items evaluate other values.
pub(super) fn stdio_uses_reserved_parameter(schema: &Value) -> bool {
    let mut pending = vec![schema];
    let mut seen = std::collections::HashSet::new();
    while let Some(node) = pending.pop() {
        if !seen.insert(std::ptr::from_ref(node)) {
            continue;
        }
        if let Some(target) = node.get("$ref") {
            pending.extend(target.as_str().and_then(|target| reference(schema, target)));
        }
        if node.get("properties").and_then(|p| p.get(STDIO_DEVICE_ARG)).is_some()
            || node.get("required").and_then(Value::as_array).is_some_and(|keys| {
                keys.iter().any(|key| key.as_str() == Some(STDIO_DEVICE_ARG))
            })
        {
            return true;
        }
        pending.extend(node.get("not"));
        for keyword in ["allOf", "anyOf", "oneOf"] {
            if let Some(branches) = node.get(keyword).and_then(Value::as_array) {
                pending.extend(branches);
            }
        }
    }
    false
}

/// Publish the routing key alongside business fields. Once that key is present
/// and valid, each transformed assertion sees the effect of removing it.
pub(super) fn stdio_parameters(upstream: &Value) -> Result<Value, StdioSchemaError> {
    if stdio_uses_reserved_parameter(upstream) {
        return Err(StdioSchemaError::ReservedParameter);
    }
    let dialect = Dialect::declared(upstream).ok_or(StdioSchemaError::UnsupportedSchema)?;
    if !supported(upstream) {
        return Err(StdioSchemaError::UnsupportedSchema);
    }
    let definitions = match dialect {
        Dialect::Draft07 => "definitions",
        Dialect::Draft2020_12 => "$defs",
    };
    let mut projection = StdioProjection {
        upstream,
        dialect,
        definitions,
        targets: Vec::new(),
        target_indices: std::collections::HashMap::new(),
    };
    let mut result = if dialect == Dialect::Draft07 && upstream.get("$ref").is_some() {
        // Putting the root $ref beside routing would disable routing. An
        // allOf branch can evaluate the resolved target at the original depth.
        let target = projection.resolve(&upstream["$ref"])?;
        let resolved = projection.project(target, true)?;
        serde_json::json!({"allOf": [resolved]})
    } else {
        projection.project(upstream, true)?
    };
    let fields = result.as_object_mut().ok_or(StdioSchemaError::UnsupportedSchema)?;
    if fields.get("type").is_some_and(|kind| {
        kind != "object"
            && !kind.as_array().is_some_and(|kinds| kinds.iter().any(|kind| kind == "object"))
    }) {
        append_schema(fields, "allOf", Value::Bool(false));
    }
    fields.insert("type".into(), Value::String("object".into()));
    if let Some(declaration) = upstream.get("$schema") {
        fields.insert("$schema".into(), declaration.clone());
    }
    let routing = serde_json::json!({
        "type": "string",
        "description": "Execution device ID."
    });
    fields.entry("properties").or_insert_with(|| Value::Object(Map::new()))[STDIO_DEVICE_ARG] = routing;
    append_schema(fields, "required", Value::String(STDIO_DEVICE_ARG.into()));

    let mut projected_targets = Map::new();
    // Register targets before visiting them. Repeated and recursive references
    // share one target for each of the two instance scopes.
    while let Some(&(target, same_instance)) = projection.targets.get(projected_targets.len()) {
        let schema = projection.project(target, same_instance)?;
        projected_targets.insert(projected_targets.len().to_string(), schema);
    }
    if !projected_targets.is_empty() {
        fields.insert(definitions.into(), Value::Object(projected_targets));
    }
    Ok(result)
}

struct StdioProjection<'a> {
    upstream: &'a Value,
    dialect: Dialect,
    definitions: &'static str,
    targets: Vec<(&'a Value, bool)>,
    target_indices: std::collections::HashMap<(*const Value, bool), usize>,
}

impl<'a> StdioProjection<'a> {
    fn resolve(&self, value: &Value) -> Result<&'a Value, StdioSchemaError> {
        value.as_str().and_then(|value| reference(self.upstream, value))
            .filter(|schema| check_shape(self.upstream, schema, self.dialect, 0))
            .ok_or(StdioSchemaError::UnsupportedSchema)
    }

    fn project_ref(&mut self, value: &Value, same_instance: bool) -> Result<Value, StdioSchemaError> {
        let target = self.resolve(value)?;
        let key = (std::ptr::from_ref(target), same_instance);
        let index = *self.target_indices.entry(key).or_insert_with(|| {
            let index = self.targets.len();
            self.targets.push((target, same_instance));
            index
        });
        Ok(Value::String(format!("#/{}/{index}", self.definitions)))
    }

    fn project(&mut self, schema: &'a Value, same_instance: bool) -> Result<Value, StdioSchemaError> {
        let Some(source) = schema.as_object() else {
            return Ok(Value::Bool(schema == &Value::Bool(true)));
        };
        if self.dialect == Dialect::Draft07 && let Some(target) = source.get("$ref") {
            return Ok(serde_json::json!({"$ref": self.project_ref(target, same_instance)?}));
        }
        let mut fields = Map::new();
        let mut literal_assertions = Vec::new();
        for (keyword, value) in source {
            let projected = match keyword.as_str() {
                // References resolve against upstream first. Only referenced
                // schemas need entries in the projected definition table.
                "$defs" | "definitions" => continue,
                "$ref" => self.project_ref(value, same_instance)?,
                "properties" => {
                    let children = value.as_object().ok_or(StdioSchemaError::UnsupportedSchema)?;
                    Value::Object(children.iter().map(|(name, schema)| {
                        Ok((name.clone(), self.project(schema, false)?))
                    }).collect::<Result<_, StdioSchemaError>>()?)
                }
                "not" => self.project(value, same_instance)?,
                "additionalProperties" | "additionalItems" => self.project(value, false)?,
                "allOf" | "anyOf" | "oneOf" => self.project_array(value, same_instance)?,
                "items" if !value.is_array() => self.project(value, false)?,
                "items" | "prefixItems" => self.project_array(value, false)?,
                "minProperties" | "maxProperties" if same_instance => {
                    let bound = value.as_u64().ok_or(StdioSchemaError::UnsupportedSchema)?;
                    Value::from(bound.saturating_add(1))
                }
                "const" if same_instance => {
                    literal_assertions.push(stdio_object_literal(value).unwrap_or(Value::Bool(false)));
                    continue;
                }
                "enum" if same_instance => {
                    let choices = value.as_array().ok_or(StdioSchemaError::UnsupportedSchema)?;
                    let choices: Vec<_> = choices.iter().filter_map(stdio_object_literal).collect();
                    literal_assertions.push(if choices.is_empty() {
                        Value::Bool(false)
                    } else {
                        serde_json::json!({"anyOf": choices})
                    });
                    continue;
                }
                _ => value.clone(),
            };
            fields.insert(keyword.clone(), projected);
        }
        if same_instance && fields.contains_key("additionalProperties") {
            fields.entry("properties").or_insert_with(|| Value::Object(Map::new()))[STDIO_DEVICE_ARG] = Value::Bool(true);
        }
        for assertion in literal_assertions {
            append_schema(&mut fields, "allOf", assertion);
        }
        Ok(Value::Object(fields))
    }

    fn project_array(&mut self, value: &'a Value, same_instance: bool) -> Result<Value, StdioSchemaError> {
        let branches = value.as_array().ok_or(StdioSchemaError::UnsupportedSchema)?;
        branches.iter().map(|schema| self.project(schema, same_instance)).collect()
    }
}

fn append_schema(fields: &mut Map<String, Value>, keyword: &str, entry: Value) {
    fields.entry(keyword).or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut().expect("schema keyword was checked").push(entry);
}

/// Match a business object exactly while leaving routing to the root schema.
fn stdio_object_literal(value: &Value) -> Option<Value> {
    let object = value.as_object().filter(|object| !object.contains_key(STDIO_DEVICE_ARG))?;
    let mut properties: Map<_, _> = object.iter().map(|(name, value)| {
        (name.clone(), serde_json::json!({"const": value}))
    }).collect();
    properties.insert(STDIO_DEVICE_ARG.to_owned(), Value::Bool(true));
    Some(serde_json::json!({
        "properties": properties,
        "required": object.keys().collect::<Vec<_>>(),
        "additionalProperties": false
    }))
}

fn reference<'a>(root: &'a Value, value: &str) -> Option<&'a Value> {
    if value == "#" {
        Some(root)
    } else {
        root.pointer(
            value
                .strip_prefix('#')
                .filter(|value| value.starts_with('/'))?,
        )
    }
}

fn check_shape(root: &Value, schema: &Value, dialect: Dialect, depth: usize) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    let nested = |value: &Value| check_shape(root, value, dialect, depth + 1);
    let result = match schema {
        Value::Bool(_) => true,
        Value::Object(fields) => fields.iter().all(|(key, value)| match key.as_str() {
            "$schema" => value
                .as_str()
                .is_some_and(|name| name.trim_end_matches('#') == dialect.uri()),
            "$ref" => value
                .as_str()
                .and_then(|value| reference(root, value))
                .is_some(),
            "$defs" if dialect == Dialect::Draft2020_12 => value
                .as_object()
                .is_some_and(|fields| fields.values().all(nested)),
            // Some MCP SDKs serialize both JSON Schema definition containers as
            // empty maps. An inactive empty container has no semantic effect and
            // is safe to tolerate; non-empty cross-dialect definitions remain a
            // protocol error rather than being silently reinterpreted.
            "definitions" if dialect == Dialect::Draft2020_12 => value
                .as_object()
                .is_some_and(Map::is_empty),
            "definitions" if dialect == Dialect::Draft07 => value
                .as_object()
                .is_some_and(|fields| fields.values().all(nested)),
            "$defs" if dialect == Dialect::Draft07 => value
                .as_object()
                .is_some_and(Map::is_empty),
            "properties" => value
                .as_object()
                .is_some_and(|fields| fields.values().all(nested)),
            // Draft 07 `items` is either one schema for every element or a
            // positional tuple; 2020-12 `items` is always a single schema and
            // the tuple form lives in `prefixItems`.
            "items" if dialect == Dialect::Draft07 => {
                value.as_array().map_or_else(
                    || nested(value),
                    |items| !items.is_empty() && items.iter().all(nested),
                )
            }
            "additionalItems" if dialect == Dialect::Draft07 => nested(value),
            "items" | "additionalProperties" | "not" => nested(value),
            "prefixItems" if dialect == Dialect::Draft2020_12 => {
                value.as_array().is_some_and(|items| {
                    !items.is_empty() && items.iter().all(nested)
                })
            }
            "allOf" | "anyOf" | "oneOf" => value.as_array().is_some_and(|items| {
                !items.is_empty() && items.iter().all(nested)
            }),
            "type" => {
                value.as_str().is_some_and(valid_type)
                    || value.as_array().is_some_and(|items| {
                        !items.is_empty()
                            && items
                                .iter()
                                .all(|item| item.as_str().is_some_and(valid_type))
                    })
            }
            "required" => value
                .as_array()
                .is_some_and(|items| items.iter().all(Value::is_string)),
            "enum" => value.as_array().is_some_and(|items| !items.is_empty()),
            "minItems" | "maxItems" | "minLength" | "maxLength" | "minProperties"
            | "maxProperties" => value.is_u64(),
            "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => {
                value.as_f64().is_some()
            }
            "pattern" => pattern(value).is_some(),
            "uniqueItems" => value.is_boolean(),
            "const" | "$comment" | "title" | "description" | "examples" | "default"
            | "readOnly" | "writeOnly" | "deprecated" | "format" => true,
            _ => false,
        }),
        _ => false,
    };
    result
}

fn pattern(value: &Value) -> Option<regex::Regex> {
    let value = value.as_str().filter(|value| value.len() <= 4096)?;
    regex::RegexBuilder::new(value)
        .size_limit(256 * 1024)
        .build()
        .ok()
}

fn valid_type(value: &str) -> bool {
    matches!(
        value,
        "null" | "boolean" | "integer" | "number" | "object" | "array" | "string"
    )
}

fn matches_type(value: &Value, kind: &str) -> bool {
    match kind {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value.as_f64().is_some_and(|number| number.fract() == 0.0)
        }
        "number" => value.is_number(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        _ => false,
    }
}

/// Total diagnostics in one body. TL-31 requires an omission notice past the
/// limit; the number itself is an implementation choice, not a contract value.
const MAX_DIAGNOSTICS: usize = 20;

/// Ceiling on the rendered body in UTF-8 bytes, notice included. Keeps one
/// rejection from producing an unbounded tool result.
const MAX_BODY_BYTES: usize = 4 * 1024;

/// Ceiling on one rendered path in UTF-8 bytes. Property names come from the
/// schema, and the discovery gate already bounds the schema, but nesting can
/// still multiply them.
const MAX_PATH_BYTES: usize = 256;

/// Ceiling on schema nodes examined by the collector. The decision never
/// depends on it: it only bounds how much of an already-rejected value is
/// described.
const MAX_COLLECT_VISITS: usize = 20_000;

/// Stands in for a property name that came from the input rather than from the
/// schema, so the body never echoes it.
const UNDECLARED: &str = "*";

const OMITTED: &str = "... further violations omitted.";

pub(in crate::device_tools) fn validate(schema: &Value, value: &Value) -> Result<(), String> {
    // A schema whose dialect declaration is not supported never reaches a
    // decision: discovery refuses it (TL-31). A boolean schema carries no
    // declaration and needs none.
    let dialect = match schema {
        Value::Object(_) => match Dialect::declared(schema) {
            Some(dialect) => dialect,
            None => {
                return Err(
                    "$: $schema: the declared JSON Schema dialect is not supported".to_owned(),
                );
            }
        },
        _ => Dialect::Draft2020_12,
    };
    // The decision is made first and on its own. It is the first-failure walk
    // the dispatch gate has always used, with no budget of any kind, so no
    // limit below can turn an accepted value into a rejection or the reverse.
    if decide(schema, schema, dialect, value, 0) {
        return Ok(());
    }
    // Only an already-rejected value is described, and only within bounds.
    let mut report = Report::default();
    collect(schema, schema, dialect, value, "$", 0, &mut report);
    Err(report.into_body())
}

/// Whether `value` satisfies `schema`. Pure boolean: no diagnostics, no limits.
/// Every `return false` corresponds to a `?` or `return Err` in the original
/// first-failure walk, so the outcome is identical for every input.
fn decide(root: &Value, schema: &Value, dialect: Dialect, value: &Value, depth: usize) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    let Some(fields) = schema.as_object() else {
        return schema == &Value::Bool(true);
    };
    let next = |schema, value| decide(root, schema, dialect, value, depth + 1);
    // Draft 07: `$ref` replaces its siblings — only the referenced schema is
    // evaluated. 2020-12: `$ref` is an ordinary assertion among its siblings.
    if dialect == Dialect::Draft07
        && let Some(target) = fields.get("$ref")
    {
        return target
            .as_str()
            .and_then(|value| reference(root, value))
            .is_some_and(|resolved| next(resolved, value));
    }
    for (key, constraint) in fields {
        let valid = match key.as_str() {
            "$ref" => {
                let Some(resolved) = constraint.as_str().and_then(|value| reference(root, value))
                else {
                    return false;
                };
                if !next(resolved, value) {
                    return false;
                }
                true
            }
            "not" => !next(constraint, value),
            "allOf" | "anyOf" | "oneOf" => {
                let Some(branches) = constraint.as_array() else {
                    return false;
                };
                let successes = branches
                    .iter()
                    .filter(|branch| decide(root, branch, dialect, value, depth + 1))
                    .count();
                match key.as_str() {
                    "allOf" => successes == branches.len(),
                    "anyOf" => successes > 0,
                    _ => successes == 1,
                }
            }
            "type" => {
                constraint.as_str().is_some_and(|kind| matches_type(value, kind))
                    || constraint.as_array().is_some_and(|kinds| {
                        kinds
                            .iter()
                            .any(|kind| kind.as_str().is_some_and(|kind| matches_type(value, kind)))
                    })
            }
            "enum" => constraint
                .as_array()
                .is_some_and(|choices| choices.contains(value)),
            "const" => constraint == value,
            "required" => value.as_object().is_none_or(|fields| {
                constraint.as_array().is_some_and(|keys| {
                    keys.iter()
                        .all(|key| key.as_str().is_some_and(|key| fields.contains_key(key)))
                })
            }),
            "properties" => {
                let pair = (value.as_object(), constraint.as_object());
                if let (Some(fields), Some(expected)) = pair {
                    for (name, value) in fields {
                        if let Some(schema) = expected.get(name)
                            && !next(schema, value)
                        {
                            return false;
                        }
                    }
                }
                true
            }
            "additionalProperties" => {
                if let Some(object) = value.as_object() {
                    for (_name, value) in object {
                        if fields
                            .get("properties")
                            .and_then(|properties| properties.get(_name))
                            .is_none()
                        {
                            if constraint == &Value::Bool(false) {
                                return false;
                            }
                            if !next(constraint, value) {
                                return false;
                            }
                        }
                    }
                }
                true
            }
            "items" | "prefixItems" | "additionalItems" => {
                if let Some(elements) = value.as_array() {
                    for (index, element) in elements.iter().enumerate() {
                        let schema = array_item_schema(fields, dialect, key, index);
                        if let Some(schema) = schema && !next(schema, element) {
                            return false;
                        }
                    }
                }
                true
            }
            "uniqueItems" => {
                constraint != &Value::Bool(true)
                    || value.as_array().is_none_or(|items| {
                        let mut seen = std::collections::HashSet::new();
                        items.iter().all(|item| seen.insert(item.to_string()))
                    })
            }
            "pattern" => value.as_str().is_none_or(|text| {
                pattern(constraint).is_some_and(|pattern| pattern.is_match(text))
            }),
            "minLength" | "maxLength" => value
                .as_str()
                .is_none_or(|text| bound(key, text.chars().count(), constraint)),
            "minItems" | "maxItems" => value
                .as_array()
                .is_none_or(|items| bound(key, items.len(), constraint)),
            "minProperties" | "maxProperties" => value
                .as_object()
                .is_none_or(|object| bound(key, object.len(), constraint)),
            "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => {
                value.as_f64().is_none_or(|value| {
                    constraint.as_f64().is_some_and(|limit| match key.as_str() {
                        "minimum" => value >= limit,
                        "maximum" => value <= limit,
                        "exclusiveMinimum" => value > limit,
                        _ => value < limit,
                    })
                })
            }
            _ => true, // Non-assertion fields were checked at discovery.
        };
        if !valid {
            return false;
        }
    }
    true
}

/// Diagnostics for an already-rejected value. Nothing here can change a
/// decision; `decide` has already returned `false`.
#[derive(Default)]
struct Report {
    lines: Vec<String>,
    bytes: usize,
    visits: usize,
    /// A limit stopped the walk while content was still unexamined. Distinct
    /// from "the body is full": exactly `MAX_DIAGNOSTICS` violations with
    /// nothing left over is complete, not truncated.
    stopped_early: bool,
}

impl Report {
    fn charge(&mut self) -> bool {
        self.visits += 1;
        if self.visits > MAX_COLLECT_VISITS {
            self.stopped_early = true;
        }
        self.visits <= MAX_COLLECT_VISITS
    }

    /// Append one line. A line that does not fit is dropped and marks the body
    /// as truncated; a body that simply reaches the last violation with room to
    /// spare is complete and is never marked.
    fn push(&mut self, line: String) {
        // Reserve the notice and its separator so the final body, notice
        // included, never exceeds MAX_BODY_BYTES.
        let reserve = OMITTED.len() + 1;
        let cost = line.len() + 1;
        if self.lines.len() >= MAX_DIAGNOSTICS || self.bytes + cost + reserve > MAX_BODY_BYTES {
            self.stopped_early = true;
            return;
        }
        self.bytes += cost;
        self.lines.push(line);
    }

    fn into_body(self) -> String {
        let mut body = self.lines.join("\n");
        if self.stopped_early {
            if !body.is_empty() {
                body.push('\n');
            }
            body.push_str(OMITTED);
        }
        body
    }
}

/// Shorten a path to `MAX_PATH_BYTES` UTF-8 bytes without splitting a character.
fn clamp_path(path: &str) -> String {
    if path.len() <= MAX_PATH_BYTES {
        return path.to_owned();
    }
    let mut end = MAX_PATH_BYTES;
    while !path.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &path[..end])
}

fn array_item_schema<'a>(
    fields: &'a Map<String, Value>,
    dialect: Dialect,
    keyword: &str,
    index: usize,
) -> Option<&'a Value> {
    let items = fields.get("items");
    match (dialect, keyword) {
        (Dialect::Draft07, "items") => match items {
            Some(Value::Array(tuple)) => tuple.get(index),
            _ => items,
        },
        (Dialect::Draft07, "additionalItems") => {
            let tuple = items?.as_array()?;
            (index >= tuple.len()).then(|| fields.get("additionalItems")).flatten()
        }
        (Dialect::Draft2020_12, "prefixItems") => fields.get("prefixItems")?.as_array()?.get(index),
        (Dialect::Draft2020_12, "items") => {
            let prefix_len = fields.get("prefixItems").and_then(Value::as_array).map_or(0, Vec::len);
            (index >= prefix_len).then_some(items).flatten()
        }
        _ => None,
    }
}

/// Walk a rejected value and record every violation that fits. Returns whether
/// `value` satisfies `schema` under the same rules as `decide`, so branch
/// keywords keep their polarity here too. Unlike `decide`, this never stops at
/// the first failure and never reports a branch the value was not meant to
/// satisfy.
fn collect(
    root: &Value,
    schema: &Value,
    dialect: Dialect,
    value: &Value,
    path: &str,
    depth: usize,
    report: &mut Report,
) -> bool {
    if depth > MAX_DEPTH {
        report.push(format!(
            "{}: $ref: schema evaluation nesting exceeds the limit",
            clamp_path(path)
        ));
        return false;
    }
    if !report.charge() {
        return false;
    }
    let Some(fields) = schema.as_object() else {
        if schema == &Value::Bool(true) {
            return true;
        }
        report.push(format!("{}: schema: this value is not permitted", clamp_path(path)));
        return false;
    };
    if dialect == Dialect::Draft07
        && let Some(target) = fields.get("$ref")
    {
        return collect_keyword(root, fields, dialect, "$ref", target, value, path, depth, report);
    }
    let mut satisfied = true;
    for (key, constraint) in fields {
        if !collect_keyword(root, fields, dialect, key, constraint, value, path, depth, report) {
            satisfied = false;
        }
        // Only the node budget ends the walk. A full body just drops further
        // lines; the decision-relevant return value is already settled.
        if report.visits > MAX_COLLECT_VISITS {
            report.stopped_early = true;
            break;
        }
    }
    satisfied
}

fn collect_keyword(
    root: &Value,
    fields: &Map<String, Value>,
    dialect: Dialect,
    key: &str,
    constraint: &Value,
    value: &Value,
    path: &str,
    depth: usize,
    report: &mut Report,
) -> bool {
    // Takes `report` as an argument rather than capturing it: a captured
    // `&mut` would live for the whole `match` and conflict with the direct
    // `report.push` / `collect(.., report)` uses in the other arms.
    let leaf = |report: &mut Report, valid: bool| {
        if valid {
            true
        } else {
            report.push(format!("{}: {key}: {}", clamp_path(path), expected(key, constraint)));
            false
        }
    };
    match key {
        "$ref" => {
            let Some(resolved) = constraint.as_str().and_then(|value| reference(root, value))
            else {
                report.push(format!(
                    "{}: $ref: local schema reference is unavailable",
                    clamp_path(path)
                ));
                return false;
            };
            collect(root, resolved, dialect, value, path, depth + 1, report)
        }
        // A branch keyword is reported as itself only. Its sub-branches are
        // judged by `decide`, which carries no collector state, so the count
        // of successes is exactly what `decide` computed.
        "not" => leaf(report, !decide(root, constraint, dialect, value, depth + 1)),
        "allOf" | "anyOf" | "oneOf" => {
            let Some(branches) = constraint.as_array() else {
                report.push(format!("{}: {key}: expected schemas", clamp_path(path)));
                return false;
            };
            let successes = branches
                .iter()
                .filter(|branch| decide(root, branch, dialect, value, depth + 1))
                .count();
            leaf(report, match key {
                "allOf" => successes == branches.len(),
                "anyOf" => successes > 0,
                _ => successes == 1,
            })
        }
        "type" => leaf(report,
            constraint.as_str().is_some_and(|kind| matches_type(value, kind))
                || constraint.as_array().is_some_and(|kinds| {
                    kinds
                        .iter()
                        .any(|kind| kind.as_str().is_some_and(|kind| matches_type(value, kind)))
                }),
        ),
        "enum" => leaf(report,
            constraint
                .as_array()
                .is_some_and(|choices| choices.contains(value)),
        ),
        "const" => leaf(report, constraint == value),
        "required" => {
            let valid = value.as_object().is_none_or(|object| {
                constraint.as_array().is_some_and(|keys| {
                    keys.iter()
                        .all(|key| key.as_str().is_some_and(|key| object.contains_key(key)))
                })
            });
            if valid {
                return true;
            }
            let (Some(object), Some(keys)) = (value.as_object(), constraint.as_array()) else {
                return leaf(report, false);
            };
            // Property names come from the schema, so naming the missing ones
            // is the correction the model needs and echoes no input.
            let missing: Vec<String> = keys
                .iter()
                .filter_map(|key| key.as_str())
                .filter(|key| !object.contains_key(*key))
                .map(|key| format!("{key:?}"))
                .collect();
            report.push(format!(
                "{}: required: the required properties [{}]",
                clamp_path(path),
                missing.join(",")
            ));
            false
        }
        "properties" => {
            let mut all_valid = true;
            if let (Some(object), Some(declared)) = (value.as_object(), constraint.as_object()) {
                for (name, item) in object {
                    if let Some(schema) = declared.get(name) {
                        let child = format!("{path}[{}]", Value::String(name.clone()));
                        if !collect(root, schema, dialect, item, &child, depth + 1, report) {
                            all_valid = false;
                        }
                    }
                }
            }
            all_valid
        }
        "additionalProperties" => {
            let mut all_valid = true;
            if let Some(object) = value.as_object() {
                let declared = fields.get("properties").and_then(Value::as_object);
                for (name, item) in object {
                    if declared.is_some_and(|properties| properties.contains_key(name)) {
                        continue;
                    }
                    if constraint == &Value::Bool(false) {
                        // The property name is input: use the fixed placeholder.
                        report.push(format!(
                            "{path}[{UNDECLARED}]: additionalProperties: \
                             remove undeclared properties"
                        ));
                        all_valid = false;
                        continue;
                    }
                    // The child is only walked to describe it; the placeholder
                    // keeps the input name out of the path.
                    let child = format!("{path}[{UNDECLARED}]");
                    if !collect(root, constraint, dialect, item, &child, depth + 1, report) {
                        all_valid = false;
                    }
                }
            }
            all_valid
        }
        "items" | "prefixItems" | "additionalItems" => {
            let mut all_valid = true;
            if let Some(elements) = value.as_array() {
                for (index, element) in elements.iter().enumerate() {
                    let schema = array_item_schema(fields, dialect, key, index);
                    if let Some(schema) = schema
                        && !collect(
                            root,
                            schema,
                            dialect,
                            element,
                            &format!("{path}[{index}]"),
                            depth + 1,
                            report,
                        )
                    {
                        all_valid = false;
                    }
                }
            }
            all_valid
        }
        "uniqueItems" => leaf(report,
            constraint != &Value::Bool(true)
                || value.as_array().is_none_or(|items| {
                    let mut seen = std::collections::HashSet::new();
                    items.iter().all(|item| seen.insert(item.to_string()))
                }),
        ),
        "pattern" => leaf(report,
            value.as_str().is_none_or(|text| {
                pattern(constraint).is_some_and(|pattern| pattern.is_match(text))
            }),
        ),
        "minLength" | "maxLength" => leaf(report,
            value
                .as_str()
                .is_none_or(|text| bound(key, text.chars().count(), constraint)),
        ),
        "minItems" | "maxItems" => leaf(report,
            value
                .as_array()
                .is_none_or(|items| bound(key, items.len(), constraint)),
        ),
        "minProperties" | "maxProperties" => leaf(report,
            value
                .as_object()
                .is_none_or(|object| bound(key, object.len(), constraint)),
        ),
        "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => leaf(report,
            value.as_f64().is_none_or(|value| {
                constraint.as_f64().is_some_and(|limit| match key {
                    "minimum" => value >= limit,
                    "maximum" => value <= limit,
                    "exclusiveMinimum" => value > limit,
                    _ => value < limit,
                })
            }),
        ),
        _ => true, // Non-assertion fields were checked at discovery.
    }
}

/// The `expected` text describes the constraint's shape only. Allowed values of
/// `enum` and `const` are never rendered: a server may put any content in them
/// and a diagnostic must not echo it. Numeric bounds and size limits are schema
/// declarations, not input, so they are safe to show as the correction.
fn expected(key: &str, constraint: &Value) -> String {
    match key {
        "enum" => "one of the declared values".to_owned(),
        "const" => "the declared constant".to_owned(),
        "type" => format!("a value of type {constraint}"),
        "minLength" | "maxLength" | "minItems" | "maxItems" | "minProperties"
        | "maxProperties" => format!("a size satisfying {key} {constraint}"),
        "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => {
            format!("a number satisfying {key} {constraint}")
        }
        "pattern" => "a string matching the declared pattern".to_owned(),
        "oneOf" | "allOf" | "anyOf" | "not" => {
            "value must satisfy the declared branches".to_owned()
        }
        _ => format!("to satisfy {key}"),
    }
}

fn bound(key: &str, length: usize, constraint: &Value) -> bool {
    constraint.as_u64().is_some_and(|limit| {
        if key.starts_with("min") {
            length as u64 >= limit
        } else {
            length as u64 <= limit
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn body(schema: &Value, value: &Value) -> String {
        validate(schema, value).expect_err("the value must be rejected")
    }

    fn lines(schema: &Value, value: &Value) -> Vec<String> {
        body(schema, value).lines().map(str::to_owned).collect()
    }

    // ---- Decisions: the normal boolean combinations, unchanged from the
    // first-failure walk. These pin polarity, especially `not`.

    #[test]
    fn not_is_satisfied_when_its_schema_fails() {
        let not = json!({"not": {"type": "string"}});
        assert_eq!(validate(&not, &json!(7)), Ok(()), "inner fails, so `not` holds");
        assert!(validate(&not, &json!("hi")).is_err(), "inner holds, so `not` fails");
        assert_eq!(lines(&not, &json!("hi")), ["$: not: value must satisfy the declared branches"]);
    }

    #[test]
    fn any_of_needs_one_branch() {
        let any = json!({"anyOf": [{"type": "string"}, {"type": "integer", "minimum": 3}]});
        assert_eq!(validate(&any, &json!("x")), Ok(()));
        assert_eq!(validate(&any, &json!(5)), Ok(()));
        let fails = "$: anyOf: value must satisfy the declared branches";
        assert_eq!(lines(&any, &json!(1.5)), [fails]);
        // A branch that is satisfied contributes nothing, even though the
        // other branch fails.
        assert_eq!(lines(&any, &json!(1)), ["$: anyOf: value must satisfy the declared branches"]);
    }

    #[test]
    fn one_of_needs_exactly_one_branch() {
        let one = json!({"oneOf": [{"type": "string"}, {"type": "integer"}]});
        assert_eq!(validate(&one, &json!("a")), Ok(()));
        assert_eq!(validate(&one, &json!(1)), Ok(()));
        // Zero branches, and two branches, both fail the same way.
        let fails = "$: oneOf: value must satisfy the declared branches";
        assert_eq!(lines(&one, &json!(1.5)), [fails]);
        let two = json!({"oneOf": [{"type": "number"}, {"minimum": 0}]});
        assert_eq!(lines(&two, &json!(5)), ["$: oneOf: value must satisfy the declared branches"]);
    }

    #[test]
    fn all_of_needs_every_branch_and_siblings_still_report() {
        // `1` fails the sibling `type` and `allOf` (1 < 10); both are listed in
        // schema declaration order.
        let all = json!({"type": "string", "allOf": [{"minimum": 10}]});
        assert_eq!(
            lines(&all, &json!(1)),
            [
                "$: type: a value of type \"string\"",
                "$: allOf: value must satisfy the declared branches",
            ]
        );
        // A string satisfies `minimum` vacuously, so `"x"` passes both.
        assert_eq!(validate(&all, &json!("x")), Ok(()));
        // Without the sibling, only the branch is reported.
        let only = json!({"allOf": [{"minimum": 10}]});
        assert_eq!(lines(&only, &json!(5)), ["$: allOf: value must satisfy the declared branches"]);
        assert_eq!(validate(&only, &json!(10)), Ok(()));
    }

    #[test]
    fn nested_properties_and_refs_return_the_child_result() {
        let schema = json!({
            "$defs": {"positive": {"type": "integer", "minimum": 1}},
            "type": "object",
            "properties": {"n": {"$ref": "#/$defs/positive"}, "s": {"type": "string"}},
            "required": ["n"]
        });
        // Deep failure inside `$ref` inside `properties` rejects the whole value.
        assert_eq!(
            lines(&schema, &json!({"n": 0, "s": "ok"})),
            ["$[\"n\"]: minimum: a number satisfying minimum 1"]
        );
        let bad = "$[\"s\"]: type: a value of type \"string\"";
        assert_eq!(lines(&schema, &json!({"n": 1, "s": 2})), [bad]);
        assert_eq!(
            lines(&schema, &json!({"s": "ok"})),
            ["$: required: the required properties [\"n\"]"]
        );
        assert_eq!(validate(&schema, &json!({"n": 1, "s": "ok"})), Ok(()));
        // Undeclared properties fail via `additionalProperties: false`.
        let closed = json!({
            "type": "object", "properties": {"a": {"type": "string"}}, "additionalProperties": false
        });
        assert_eq!(
            lines(&closed, &json!({"a": "x", "INPUT-SECRET-KEY": 1})),
            ["$[*]: additionalProperties: remove undeclared properties"]
        );
    }

    // ---- Body: several violations, exact counts, the cap and its notice.

    #[test]
    fn every_violation_is_listed() {
        let schema = json!({
            "type": "object",
            "required": ["name"],
            "properties": {
                "name": {"type": "string"},
                "count": {"type": "integer", "minimum": 1},
                "tags": {"type": "array", "items": {"type": "string", "minLength": 2}}
            },
            "additionalProperties": false
        });
        let value = json!({"count": 0, "tags": ["a", 7], "extra": true});
        let mut actual = lines(&schema, &value);
        let mut expected = vec![
            "$[\"count\"]: minimum: a number satisfying minimum 1".to_owned(),
            "$[\"tags\"][0]: minLength: a size satisfying minLength 2".to_owned(),
            "$[\"tags\"][1]: type: a value of type \"string\"".to_owned(),
            "$[*]: additionalProperties: remove undeclared properties".to_owned(),
            "$: required: the required properties [\"name\"]".to_owned(),
        ];
        actual.sort();
        expected.sort();
        assert_eq!(actual.len(), 5);
        assert_eq!(actual, expected);
    }

    #[test]
    fn exactly_the_cap_is_complete_and_bears_no_notice() {
        let string = json!({"type": "string"});
        let schema = json!({"type": "array", "prefixItems": vec![string; MAX_DIAGNOSTICS]});
        let value = Value::Array((0..MAX_DIAGNOSTICS).map(|_| json!(0)).collect());
        let text = body(&schema, &value);
        let listed: Vec<&str> = text.lines().collect();
        assert_eq!(listed.len(), MAX_DIAGNOSTICS, "{text}");
        assert!(!text.contains(OMITTED), "a complete report must not claim omissions: {text}");
    }

    #[test]
    fn one_past_the_cap_is_dropped_and_announced() {
        let string = json!({"type": "string"});
        let schema = json!({"type": "array", "prefixItems": vec![string; MAX_DIAGNOSTICS + 1]});
        let value = Value::Array((0..MAX_DIAGNOSTICS + 1).map(|_| json!(0)).collect());
        let text = body(&schema, &value);
        let listed: Vec<&str> = text.lines().collect();
        assert_eq!(listed.len(), MAX_DIAGNOSTICS + 1, "{text}");
        assert_eq!(listed[MAX_DIAGNOSTICS], OMITTED);
        let last = format!("$[{}]: type: a value of type \"string\"", MAX_DIAGNOSTICS - 1);
        assert_eq!(listed[MAX_DIAGNOSTICS - 1], last);
    }

    #[test]
    fn the_body_is_bounded_in_utf8_bytes_notice_included() {
        // A long declared property name makes each path long, so bytes, not
        // line count, is what fills the body. Multi-byte characters keep the
        // clamp honest about UTF-8 boundaries.
        let name = "é".repeat(200);
        let schema = json!({"type": "object", "properties": {name.clone(): {"type": "string"}}});
        let single = body(&schema, &json!({name.clone(): 1}));
        let per_line = single.lines().next().unwrap().len() + 1;
        assert!(per_line > MAX_PATH_BYTES, "the fixture must produce long lines: {per_line}");
        // Fill an array with objects that each violate the same long path.
        let item = json!({"type": "object", "properties": {name.clone(): {"type": "string"}}});
        let schema = json!({"type": "array", "prefixItems": vec![item; MAX_DIAGNOSTICS]});
        let value = Value::Array((0..MAX_DIAGNOSTICS).map(|_| json!({name.clone(): 1})).collect());
        let text = body(&schema, &value);
        // Lines are appended while they fit with the notice reserved; the next
        // one is dropped and announced. Compute the exact count the same way.
        let reserve = OMITTED.len() + 1;
        let mut bytes = 0usize;
        let mut fitting = 0usize;
        while fitting < MAX_DIAGNOSTICS && bytes + per_line + reserve <= MAX_BODY_BYTES {
            bytes += per_line;
            fitting += 1;
        }
        let listed = text.lines().count();
        assert_eq!(listed, fitting + 1, "listed lines plus the notice: {text}");
        assert!(text.ends_with(OMITTED), "{text}");
        assert!(text.len() <= MAX_BODY_BYTES, "{} bytes", text.len());
    }

    #[test]
    fn paths_are_clamped_without_splitting_a_character() {
        // The path is `$["` (3 bytes) + name + `"]`. Two inputs pin both sides
        // of the boundary; neither can be replaced by the other.
        //
        // (1) "é" STRADDLES byte 256: 252 ASCII put it at 255..256 (2 bytes).
        //     `is_char_boundary(256)` is false, so the clamp backs off to 255
        //     and the character is dropped whole, never split.
        let name = format!("{}é", "a".repeat(252));
        let schema = json!({"type": "object", "properties": {name.clone(): {"type": "string"}}});
        let text = body(&schema, &json!({name.clone(): 1}));
        let first = text.lines().next().unwrap();
        let expected_path = format!("$[\"{}…", "a".repeat(252));
        assert_eq!(first, format!("{expected_path}: type: a value of type \"string\""));
        // Backed off one byte from the cap to stay on a character boundary.
        assert_eq!(expected_path.len() - "…".len(), MAX_PATH_BYTES - 1);
        // (2) "é" STARTS at byte 256: 253 ASCII put it at 256..257.
        //     `is_char_boundary(256)` is true, so the cut lands exactly on the
        //     cap and the 253 ASCII that fit are all kept.
        let name = format!("{}é", "a".repeat(253));
        let schema = json!({"type": "object", "properties": {name.clone(): {"type": "string"}}});
        let first = body(&schema, &json!({name.clone(): 1})).lines().next().unwrap().to_owned();
        let expected_path = format!("$[\"{}…", "a".repeat(253));
        assert_eq!(first, format!("{expected_path}: type: a value of type \"string\""));
        // Exactly on the cap.
        assert_eq!(expected_path.len() - "…".len(), MAX_PATH_BYTES);
        // A name that fits is rendered whole, with its closing bracket.
        let short = "ok";
        let schema = json!({"type": "object", "properties": {short: {"type": "string"}}});
        let rendered = "$[\"ok\"]: type: a value of type \"string\"";
        assert_eq!(lines(&schema, &json!({short: 1})), [rendered]);
    }

    // ---- The decision never depends on the collector's limits.

    #[test]
    fn a_valid_value_larger_than_the_collector_budget_is_accepted() {
        // More nodes than the collector will ever visit, and all of them valid.
        let elements = MAX_COLLECT_VISITS + 10;
        let schema = json!({
            "type": "array",
            "items": {"type": "object", "properties": {"x": {"type": "object"}}}
        });
        let value = Value::Array((0..elements).map(|_| json!({"x": {}})).collect());
        assert_eq!(validate(&schema, &value), Ok(()));
    }

    #[test]
    fn a_rejected_value_larger_than_the_collector_budget_stays_rejected() {
        let elements = MAX_COLLECT_VISITS + 10;
        let schema = json!({"type": "array", "items": {"type": "string"}});
        let value = Value::Array((0..elements).map(|_| json!(0)).collect());
        let text = body(&schema, &value);
        assert!(text.ends_with(OMITTED), "{text}");
        assert_eq!(text.lines().count(), MAX_DIAGNOSTICS + 1);
    }

    #[test]
    fn branch_success_counts_ignore_the_collector() {
        // The 21st branch is the one that satisfies `anyOf`. A collector that
        // counted branches against its own line cap would miss it.
        let failing = json!({"type": "string"});
        let mut branches = vec![failing; MAX_DIAGNOSTICS + 5];
        branches.push(json!({"type": "integer"}));
        let schema = json!({"anyOf": branches});
        assert_eq!(validate(&schema, &json!(7)), Ok(()));
        // And `not` over a wide schema still uses the inner decision only.
        let wide = json!({"not": {"anyOf": vec![json!({"type": "string"}); MAX_DIAGNOSTICS + 5]}});
        assert_eq!(validate(&wide, &json!(7)), Ok(()));
        assert!(validate(&wide, &json!("x")).is_err());
    }

    // ---- Nothing from the input is echoed.

    #[test]
    fn diagnostics_never_echo_input_or_allowed_values() {
        let schema = json!({
            "type": "object",
            "properties": {
                "level": {"enum": ["SECRET-ALLOWED-A", "SECRET-ALLOWED-B"]},
                "mode": {"const": "SECRET-CONST"},
                "token": {"type": "string"}
            },
            "additionalProperties": false
        });
        let text = body(&schema, &json!({
            "level": "INPUT-SECRET-1", "mode": "INPUT-SECRET-2",
            "token": "INPUT-SECRET-3", "INPUT-SECRET-KEY": 1
        }));
        for secret in [
            "SECRET-ALLOWED-A", "SECRET-ALLOWED-B", "SECRET-CONST",
            "INPUT-SECRET-1", "INPUT-SECRET-2", "INPUT-SECRET-3", "INPUT-SECRET-KEY",
        ] {
            assert!(!text.contains(secret), "diagnostic leaked {secret}: {text}");
        }
        assert_eq!(
            text.lines().collect::<Vec<_>>(),
            [
                "$[\"level\"]: enum: one of the declared values",
                "$[\"mode\"]: const: the declared constant",
                "$[*]: additionalProperties: remove undeclared properties",
            ]
        );
    }

    #[test]
    fn required_names_only_the_missing_properties() {
        let schema = json!({"type": "object", "required": ["a", "b", "c"]});
        assert_eq!(
            lines(&schema, &json!({"b": 1})),
            ["$: required: the required properties [\"a\",\"c\"]"]
        );
        assert_eq!(validate(&schema, &json!({"a": 1, "b": 2, "c": 3})), Ok(()));
    }

    // ---- A compact table of decisions shared with the first-failure walk.

    #[test]
    fn decisions_match_the_first_failure_walk() {
        let cases: Vec<(Value, Value, bool)> = vec![
            (json!({"type": "string"}), json!(1), false),
            (json!({"type": ["string", "null"]}), json!(null), true),
            (json!({"type": "integer"}), json!(1.0), true),
            (json!({"type": "integer"}), json!(1.5), false),
            (json!({"const": "x"}), json!("x"), true),
            (json!({"enum": [1, 2]}), json!(3), false),
            (json!({"uniqueItems": true}), json!([1, 1]), false),
            (json!({"uniqueItems": true}), json!([1, 2]), true),
            (json!({"pattern": "^[a-z]+$"}), json!("abc"), true),
            (json!({"pattern": "^[a-z]+$"}), json!("abC"), false),
            (json!({"maxLength": 2}), json!("abc"), false),
            (json!({"minItems": 1}), json!([]), false),
            (json!({"maxProperties": 0}), json!({"a": 1}), false),
            (json!({"exclusiveMaximum": 1}), json!(1), false),
            (json!({"additionalProperties": false}), json!({"a": 1}), false),
            (json!({"additionalProperties": {"type": "string"}}), json!({"a": 1}), false),
            (json!({"items": {"type": "string"}}), json!([1]), false),
            (json!(true), json!(1), true),
            (json!(false), json!(1), false),
            (json!({"minLength": 5}), json!(1), true),
            (json!({"required": ["a"]}), json!("not an object"), true),
        ];
        for (schema, value, accepted) in cases {
            assert_eq!(validate(&schema, &value).is_ok(), accepted, "{schema} vs {value}");
        }
    }

    #[test]
    fn excessive_nesting_is_refused() {
        // Depth is driven by the VALUE through a `$ref` cycle. Discovery cannot
        // see this: `check_shape` only checks that a `$ref` resolves and does
        // not follow it, so the schema itself is shallow and legal while a deep
        // value walks `properties` -> `$ref` -> `properties` at run time. This
        // is the real path to the depth limit, unlike literal nesting.
        let schema = json!({
            "$defs": {"node": {
                "type": "object",
                "properties": {"next": {"$ref": "#/$defs/node"}}
            }},
            "$ref": "#/$defs/node"
        });
        // Each `next` costs two levels (the `$ref`, then the resolved `node`),
        // so the leaf sits at depth 2N + 1.
        let nest = |levels: usize| {
            let mut value = json!(1);
            for _ in 0..levels {
                value = json!({"next": value});
            }
            value
        };
        // One past the limit (N = 24 -> depth 49): refused for depth, and the
        // body says so.
        let text = body(&schema, &nest(MAX_DEPTH / 2));
        assert!(text.contains("schema evaluation nesting exceeds the limit"), "{text}");
        // Exactly inside the limit (N = 23 -> depth 47): examined, not refused
        // for depth. The leaf `1` fails `type` with its own path and keyword.
        let text = body(&schema, &nest(MAX_DEPTH / 2 - 1));
        assert!(!text.contains("nesting exceeds the limit"), "{text}");
        let path = format!("${}", r#"["next"]"#.repeat(MAX_DEPTH / 2 - 1));
        assert_eq!(text, format!("{path}: type: a value of type \"object\""));
        // A deep but valid value of the same shape is accepted.
        let mut deep = json!({});
        for _ in 0..(MAX_DEPTH / 2 - 2) {
            deep = json!({"next": deep});
        }
        assert_eq!(validate(&schema, &deep), Ok(()));
    }

    // ---- Dialects (TL-31): the root `$schema` declaration selects the
    // semantics; the two supported dialects disagree on tuple items,
    // additionalItems, $ref siblings and the definition container.

    const D07: &str = "http://json-schema.org/draft-07/schema#";
    const D2020: &str = "https://json-schema.org/draft/2020-12/schema";

    #[test]
    fn stdio_flat_closed_schema_has_a_required_peer_routing_field() {
        let upstream = json!({
            "type": "object",
            "properties": {"device_id": {"type": "integer"}, "arguments": {"type": "string"}},
            "required": ["device_id", "arguments"],
            "additionalProperties": false,
            "minProperties": 2,
            "maxProperties": 2
        });
        let flat = stdio_parameters(&upstream).unwrap();
        assert!(supported(&flat), "{flat}");
        assert_eq!(flat["properties"]["device_id"], json!({"type": "integer"}));
        assert_eq!(flat["properties"]["arguments"], json!({"type": "string"}));
        assert_eq!(flat["properties"]["$device_id"]["type"], "string");
        assert!(flat["properties"]["$device_id"].get("enum").is_none());
        assert!(validate(&flat, &json!({"$device_id":"runner-b", "device_id":7, "arguments":"x"})).is_ok());
        for invalid in [
            json!({"device_id":7, "arguments":"x"}),
            json!({"$device_id":7, "device_id":7, "arguments":"x"}),
            json!({"$device_id":"runner-b", "device_id":7, "arguments":{}}),
            json!({"$device_id":"runner-b", "device_id":7, "arguments":"x", "extra":0}),
        ] {
            assert!(validate(&flat, &invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn stdio_references_use_the_schema_for_the_correct_instance() {
        for (dialect, definitions) in [(D07, "definitions"), (D2020, "$defs")] {
            let upstream = json!({
                "$schema": dialect,
                (definitions): {"no/de~node": {
                    "type": "object", "required": ["count"], "additionalProperties": false,
                    "properties": {
                        "count": {"type": "integer"}, "child": {"$ref": "#"},
                        "modernOnly": {"type": "boolean"}
                    },
                    "maxProperties": 3
                }},
                "$ref": format!("#/{definitions}/no~1de~0node"),
                "required": ["modernOnly"]
            });
            let flat = stdio_parameters(&upstream).unwrap();
            assert!(supported(&flat), "{flat}");
            assert_eq!(flat["$schema"], dialect);
            let modern = dialect == D2020;
            for (business, expected) in [
                (json!({"count": 7, "modernOnly": true, "child": {"count": 8, "modernOnly": true}}), true),
                (json!({"count": 7, "modernOnly": true, "child": {"count": 8}}), !modern),
                (json!({"count": 7, "modernOnly": true, "child": {"count": 8, "$device_id": "nested-invalid"}}), false),
                (json!({"count": "wrong", "modernOnly": true}), false),
                (json!({"count": 7, "modernOnly": true, "extra": 1}), false),
            ] {
                let mut call = business.clone();
                call[STDIO_DEVICE_ARG] = json!("runner");
                assert_eq!(validate(&upstream, &business).is_ok(), expected, "{dialect}: {business}");
                assert_eq!(validate(&flat, &call).is_ok(), expected, "{dialect}: {call}");
            }
            assert_eq!(validate(&flat, &json!({"$device_id":"runner", "count": 7})).is_ok(), !modern);
            assert!(validate(&flat, &json!({"count": 7})).is_err());
        }
    }

    #[test]
    fn stdio_same_instance_composition_preserves_branches_and_literals() {
        let upstream = json!({
            "allOf": [
                {"minProperties": 1, "maxProperties": 2},
                {"anyOf": [{"required": ["count"]}, {"required": ["mode"]}]},
                {"oneOf": [
                    {"required": ["count"], "additionalProperties": {"type": "integer"}},
                    {"enum": [{"mode":"strict"}, {"mode":{"$device_id":"nested"}}, null]}
                ]},
                {"not": {"const": {"count": 0}}}
            ]
        });
        let flat = stdio_parameters(&upstream).unwrap();
        assert!(supported(&flat), "{flat}");
        for (business, expected) in [
            (json!({}), false),
            (json!({"count": 0}), false),
            (json!({"count": 0, "more": 1}), true),
            (json!({"count": 1, "more": 2, "extra": 3}), false),
            (json!({"count": 1, "more": "invalid"}), false),
            (json!({"mode": "strict"}), true),
            (json!({"mode": {"$device_id":"nested"}}), true),
            (json!({"mode": "strict", "extra": 3}), false),
        ] {
            let mut call = business.clone();
            call[STDIO_DEVICE_ARG] = json!("runner");
            assert_eq!(validate(&upstream, &business).is_ok(), expected, "{business}");
            assert_eq!(validate(&flat, &call).is_ok(), expected, "{call}");
        }
    }

    #[test]
    fn stdio_rejects_reservations_only_in_the_root_parameter_namespace() {
        for collision in [
            json!({"properties": {"$device_id": true}}),
            json!({"required": ["$device_id"]}),
            json!({"not": {"oneOf": [{"properties": {"$device_id": false}}]}}),
            json!({"$schema": D07, "definitions": {"route": {"required": ["$device_id"]}}, "$ref": "#/definitions/route"}),
            json!({"$defs": {"route": {"$ref": "#/$defs/route", "properties": {"$device_id": true}}}, "$ref": "#/$defs/route"}),
        ] {
            assert!(stdio_uses_reserved_parameter(&collision), "{collision}");
            assert_eq!(stdio_parameters(&collision), Err(StdioSchemaError::ReservedParameter));
        }
        let upstream = json!({
            "$defs": {"nested": {
                "properties": {"$device_id": {"type": "integer"}},
                "required": ["$device_id"], "additionalProperties": false
            }},
            "properties": {"child": {"$ref": "#/$defs/nested"}},
            "additionalProperties": {"$ref": "#/$defs/nested"}
        });
        assert!(!stdio_uses_reserved_parameter(&upstream));
        let flat = stdio_parameters(&upstream).unwrap();
        assert!(supported(&flat), "{flat}");
        assert!(validate(&flat, &json!({"$device_id": "runner", "child": {"$device_id": 1}, "extra": {"$device_id": 2}})).is_ok());
        assert!(validate(&flat, &json!({"$device_id": "runner", "child": {"$device_id": "wrong"}})).is_err());
        let declared_beside_ref = json!({"$schema": D07, "properties": {"$device_id": false}, "allOf": [{"required": ["$device_id"]}], "definitions": {"t": true}, "$ref": "#/definitions/t"});
        assert_eq!(stdio_parameters(&declared_beside_ref), Err(StdioSchemaError::ReservedParameter));
    }

    #[test]
    fn stdio_rejects_references_that_do_not_target_a_supported_schema() {
        let upstream = json!({"type":"object", "default":{"required":"not a schema"}, "$ref":"#/default"});
        assert_eq!(stdio_parameters(&upstream), Err(StdioSchemaError::UnsupportedSchema));
    }

    #[test]
    fn stdio_refs_to_one_target_are_shared_per_instance_scope() {
        let target = json!({"description": "x".repeat(1024), "maxProperties": 1});
        let branch = json!({"$ref": "#/$defs/target"});
        let upstream = json!({
            "$defs": {"target": target},
            "allOf": vec![branch.clone(); 100],
            "properties": {"child": branch}
        });
        let flat = stdio_parameters(&upstream).unwrap();
        assert!(supported(&flat), "{flat}");
        let encoded_size = serde_json::to_vec(&flat).unwrap().len();
        assert!(encoded_size < 6 * 1024, "{encoded_size} bytes");
        assert!(validate(&flat, &json!({"$device_id":"runner", "child":{"one":1}})).is_ok());
        assert!(validate(&flat, &json!({"$device_id":"runner", "child":{"one":1,"two":2}})).is_err());
    }

    #[test]
    fn dialect_declaration_selects_the_supported_vocabulary() {
        // Absent `$schema` keeps the 2020-12 default; both explicit dialect
        // URIs are accepted, with or without the trailing `#`.
        assert!(supported(&json!({"type": "array", "prefixItems": [{"type": "string"}]})));
        assert!(supported(&json!({"$schema": D2020, "type": "array", "prefixItems": [{"type": "string"}]})));
        assert!(supported(&json!({"$schema": D07, "type": "array", "items": [{"type": "string"}], "additionalItems": false})));
        assert!(supported(&json!({"$schema": D07, "definitions": {"a": {"type": "string"}}, "$ref": "#/definitions/a"})));
        // Each dialect refuses the other's exclusive keywords.
        assert!(!supported(&json!({"$schema": D07, "prefixItems": [{"type": "string"}]})));
        assert!(!supported(&json!({"$schema": D07, "$defs": {"a": {"type": "string"}}})));
        assert!(!supported(&json!({"$schema": D2020, "additionalItems": false})));
        assert!(!supported(&json!({"$schema": D2020, "definitions": {"a": {"type": "string"}}})));
        assert!(!supported(&json!({"$schema": D2020, "items": [{"type": "string"}]})));
        // Unknown dialects, non-string declarations and mixed nested
        // declarations are refused, never interpreted under the default.
        assert!(!supported(&json!({"$schema": "https://json-schema.org/draft/2019-09/schema", "type": "object"})));
        assert!(!supported(&json!({"$schema": "http://json-schema.org/draft-04/schema#", "type": "object"})));
        assert!(!supported(&json!({"$schema": 7, "type": "object"})));
        assert!(!supported(&json!({"$schema": D2020, "properties": {"a": {"$schema": D07, "type": "string"}}})));
        assert!(!supported(&json!({"$schema": D07, "properties": {"a": {"$schema": D2020, "type": "string"}}})));
        // The same nested declaration is fine.
        assert!(supported(&json!({"$schema": D07, "properties": {"a": {"$schema": D07, "type": "string"}}})));
    }

    #[test]
    fn draft07_tuple_items_check_position_by_position() {
        let schema = json!({
            "$schema": D07, "type": "array",
            "items": [{"type": "string"}, {"type": "integer"}],
            "additionalItems": {"type": "boolean"}
        });
        assert_eq!(validate(&schema, &json!(["a", 1, true])), Ok(()));
        // Position 1 wants an integer; the extra element wants a boolean.
        let text = body(&schema, &json!(["a", "b", 2]));
        assert!(text.contains(r#"$[1]: type: a value of type "integer""#), "{text}");
        assert!(text.contains(r#"$[2]: type: a value of type "boolean""#), "{text}");
        // `additionalItems: false` closes the tuple.
        let closed = json!({
            "$schema": D07, "type": "array",
            "items": [{"type": "string"}], "additionalItems": false
        });
        assert_eq!(validate(&closed, &json!(["a"])), Ok(()));
        assert!(validate(&closed, &json!(["a", 1])).is_err());
        // Without `additionalItems` the rest is unconstrained; a shorter
        // array only checks the positions it has.
        let open = json!({"$schema": D07, "type": "array", "items": [{"type": "string"}]});
        assert_eq!(validate(&open, &json!(["a", 1, {}])), Ok(()));
        assert_eq!(validate(&open, &json!([])), Ok(()));
        // A single (non-array) `items` schema still covers every element, and
        // `additionalItems` is inert without a tuple.
        let single = json!({
            "$schema": D07, "type": "array",
            "items": {"type": "string"}, "additionalItems": false
        });
        assert_eq!(validate(&single, &json!(["a", "b"])), Ok(()));
        assert!(validate(&single, &json!(["a", 1])).is_err());
    }

    #[test]
    fn draft07_ref_replaces_its_siblings() {
        // The sibling `type: string` must NOT apply in Draft 07: the integer
        // satisfies the referenced schema and passes.
        let schema = json!({
            "$schema": D07,
            "definitions": {"n": {"type": "integer"}},
            "properties": {"v": {"$ref": "#/definitions/n", "type": "string"}}
        });
        assert!(supported(&schema));
        assert_eq!(validate(&schema, &json!({"v": 7})), Ok(()));
        assert!(validate(&schema, &json!({"v": "x"})).is_err());
        // The same shape under 2020-12 evaluates the sibling too, so the
        // integer now fails `type: string`.
        let modern = json!({
            "$schema": D2020,
            "$defs": {"n": {"type": "integer"}},
            "properties": {"v": {"$ref": "#/$defs/n", "type": "string"}}
        });
        assert!(supported(&modern));
        assert!(validate(&modern, &json!({"v": 7})).is_err());
        assert!(validate(&modern, &json!({"v": "x"})).is_err());
    }

    #[test]
    fn empty_inactive_definition_containers_are_compatible_but_non_empty_are_not() {
        assert!(supported(&json!({
            "type": "object", "$defs": {}, "definitions": {},
            "properties": {"value": {"type": "string"}}
        })));
        assert!(!supported(&json!({
            "type": "object", "$defs": {},
            "definitions": {"legacy": {"type": "string"}}
        })));
        assert!(supported(&json!({
            "$schema": D07, "type": "object", "definitions": {}, "$defs": {}
        })));
        assert!(!supported(&json!({
            "$schema": D07, "type": "object", "$defs": {"modern": {"type": "string"}}
        })));
    }

    #[test]
    fn draft07_definitions_resolve_and_defs_do_not() {
        let schema = json!({
            "$schema": D07,
            "definitions": {"positive": {"type": "integer", "minimum": 1}},
            "type": "object",
            "properties": {"n": {"$ref": "#/definitions/positive"}},
            "required": ["n"]
        });
        assert!(supported(&schema));
        assert_eq!(validate(&schema, &json!({"n": 1})), Ok(()));
        assert_eq!(
            lines(&schema, &json!({"n": 0})),
            ["$[\"n\"]: minimum: a number satisfying minimum 1"]
        );
        // A `$defs` pointer does not resolve in a Draft 07 document.
        let wrong = json!({"$schema": D07, "$defs": {"a": {"type": "string"}}, "$ref": "#/$defs/a"});
        assert!(!supported(&wrong));
    }

    #[test]
    fn an_undeclared_dialect_never_reaches_a_decision() {
        // Discovery refuses these; if one is still handed to `validate` (a
        // stored declaration), it fails closed instead of guessing 2020-12.
        let unknown = json!({"$schema": "https://json-schema.org/draft/2019-09/schema", "type": "string"});
        let text = body(&unknown, &json!("x"));
        assert!(text.contains("$schema"), "{text}");
        assert!(text.contains("dialect"), "{text}");
    }
}


#[cfg(test)]
mod real_schema_tests {
    use super::*;

    #[test]
    fn real_structure_change_schema_is_supported() {
        let schema: Value = serde_json::from_str("{\"type\": \"object\", \"properties\": {\"input\": {\"$defs\": {\"Content\": {\"type\": \"object\", \"properties\": {\"categoryId\": {\"type\": \"string\"}, \"displayConditionIds\": {\"type\": \"array\", \"items\": {\"type\": \"string\"}}, \"executionType\": {\"type\": \"string\", \"description\": \"执行方式：agent（默认，专家/专家团）或dev_tool（开发工具）。开发工具不绑定具体客户端，resources传空列表，发起时由登录成员选择工具\"}, \"id\": {\"type\": \"string\"}, \"name\": {\"type\": \"string\"}, \"prompt\": {\"type\": \"string\"}, \"resources\": {\"type\": \"array\", \"items\": {\"type\": \"object\", \"properties\": {\"description\": {\"type\": \"string\"}, \"id\": {\"type\": \"string\"}, \"name\": {\"type\": \"string\"}, \"provider\": {\"type\": \"string\"}, \"sourceId\": {\"type\": \"string\"}, \"type\": {\"type\": \"string\"}}, \"required\": [\"description\", \"id\", \"name\", \"provider\", \"sourceId\", \"type\"]}}, \"summary\": {\"type\": \"string\"}, \"version\": {\"type\": \"integer\", \"format\": \"int64\"}}, \"required\": [\"categoryId\", \"displayConditionIds\", \"id\", \"name\", \"prompt\", \"resources\", \"summary\", \"version\"]}}, \"type\": \"object\", \"properties\": {\"command\": {\"$ref\": \"#/$defs/Content\"}, \"commandId\": {\"type\": \"string\"}, \"commands\": {\"type\": \"array\", \"items\": {\"$ref\": \"#/$defs/Content\"}}, \"conversationId\": {\"type\": \"string\"}, \"description\": {\"type\": \"string\"}, \"goal\": {\"type\": \"string\"}, \"ids\": {\"type\": \"array\", \"items\": {\"type\": \"string\"}}, \"workspaceApiKey\": {\"type\": \"string\", \"description\": \"Workspace calls pass the workspace API key here; bot entry points send it in the Workspace-Api-Key header\"}, \"name\": {\"type\": \"string\"}, \"operation\": {\"type\": \"string\"}, \"planTaskId\": {\"type\": \"string\"}, \"projectId\": {\"type\": \"string\"}, \"requestId\": {\"type\": \"string\"}, \"stageId\": {\"type\": \"string\"}}, \"required\": [\"command\", \"commandId\", \"commands\", \"conversationId\", \"description\", \"goal\", \"ids\", \"name\", \"operation\", \"planTaskId\", \"projectId\", \"requestId\", \"stageId\"], \"description\": \"当前workspaceApiKey、projectId、唯一requestId、当前工作台conversationId、operation和对应结构参数\"}}, \"required\": [\"input\"], \"additionalProperties\": false}").unwrap();
        assert!(supported(&schema), "schema should be supported");
    }
}
